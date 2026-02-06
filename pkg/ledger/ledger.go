package ledger

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math/rand"
	"os"
	"path/filepath"
	"unsafe"

	"github.com/cespare/xxhash"
	"go.uber.org/multierr"
	"golang.org/x/exp/slices"
)

type BlockType = uint64

const (
	BlockInline BlockType = 0
	BlockLarge  BlockType = 1 << 63
)

var magic = []byte("LEDGER^@")
var magicLFS = []byte("LFS^2023")

const (
	BlockSize         = 1024
	HeaderSize        = int64(unsafe.Sizeof(header{}))
	LFSHeaderSize     = int64(unsafe.Sizeof(largeHeader{}))
	InlinePayloadSize = BlockSize - int(unsafe.Sizeof(blockBase{}))
)

type Subscriber func(event *Event) bool

type Encodable interface {
	Encode() ([]byte, error)
}

type Ledger struct {
	store       *os.File
	lfs         *os.File
	lock        RWSpinLock
	events      chan *Event
	subscribers []Subscriber
	header      *header
	largeHeader *largeHeader
}

// on disk format is a header followed by N blocks
type header struct {
	Magic    [8]byte
	Seed     uint64
	LastHash uint64
	LastId   int64
}

type largeHeader struct {
	Magic [8]byte
	Size  int64
}

type blockBase struct {
	Id     int64
	Size   int64
	Type   BlockType
	Parent uint64
	Hash   uint64
}

type block struct {
	Base    blockBase
	Payload [InlinePayloadSize]byte
}

// what the user sees, we make the distinction because the payload is variable size
// and may be bigger than the inline payload size so it's represented as a slice
type Event struct {
	Id      int64
	Size    int64
	Type    BlockType
	Parent  uint64
	Hash    uint64
	Payload []byte
}

func New(ctx context.Context, path string, name string) (*Ledger, error) {

	flags := os.O_RDWR | os.O_CREATE | os.O_TRUNC

	storeName := filepath.Join(path, name+".bin")
	lfsName := filepath.Join(path, name+".lfs")

	store, err := os.OpenFile(storeName, flags, 0644)
	if err != nil {
		return nil, err
	}

	lfs, err := os.OpenFile(lfsName, flags, 0644)
	if err != nil {
		store.Close()
		return nil, err
	}

	// read or initialize the header as needed
	header := &header{}
	if err := readHeader(store, header); err != nil {
		if !errors.Is(err, io.EOF) {
			return nil, err
		}

		copy(header.Magic[:], magic)
		header.Seed = rand.Uint64()
		header.LastHash = header.Seed
		if err := writeHeader(store, header); err != nil {
			return nil, err
		}
	}

	if !slices.Equal(header.Magic[:], magic) {
		return nil, errors.New("not an event store file")
	}

	largeHeader := &largeHeader{}
	if err := readHeaderLFS(lfs, largeHeader); err != nil {
		if !errors.Is(err, io.EOF) {
			return nil, err
		}

		copy(largeHeader.Magic[:], magicLFS)
		largeHeader.Size = 0
		if err := writeHeaderLFS(lfs, largeHeader); err != nil {
			return nil, err
		}
	}

	if !slices.Equal(largeHeader.Magic[:], magicLFS) {
		return nil, errors.New("not an event store LFS file")
	}

	ledger := &Ledger{
		store:       store,
		lfs:         lfs,
		events:      make(chan *Event),
		header:      header,
		largeHeader: largeHeader,
	}

	// make sure we are starting with a consistent state
	if err = ledger.Validate(); err != nil {
		return nil, err
	}

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event := <-ledger.events:
				for _, sub := range ledger.subscribers {
					if !sub(event) {
						break
					}
				}
			}
		}
	}()

	return ledger, nil
}

func (l *Ledger) Close() error {
	return multierr.Append(l.store.Close(), l.lfs.Close())
}

func (l *Ledger) AddSubscriber(sub Subscriber) {
	l.subscribers = append(l.subscribers, sub)
}

func readHeaderLFS(r io.ReaderAt, hdr *largeHeader) error {
	bs := (*(*[LFSHeaderSize]byte)(unsafe.Pointer(hdr)))[:]
	_, err := r.ReadAt(bs, 0)
	return err
}

func writeHeaderLFS(r io.WriterAt, hdr *largeHeader) error {
	bs := (*(*[LFSHeaderSize]byte)(unsafe.Pointer(hdr)))[:]
	_, err := r.WriteAt(bs, 0)
	return err
}

func readHeader(r io.ReaderAt, hdr *header) error {
	bs := (*(*[HeaderSize]byte)(unsafe.Pointer(hdr)))[:]
	_, err := r.ReadAt(bs, 0)
	return err
}

func writeHeader(r io.WriterAt, hdr *header) error {
	bs := (*(*[HeaderSize]byte)(unsafe.Pointer(hdr)))[:]
	_, err := r.WriteAt(bs, 0)
	return err
}

func readBlockAt(r io.ReaderAt, bl *block, off int64) error {
	bs := (*(*[BlockSize]byte)(unsafe.Pointer(bl)))[:]
	_, err := r.ReadAt(bs, off)
	return err
}

func writeBlockAt(w io.WriterAt, bl *block, off int64) error {

	//return binary.Write(w, binary.LittleEndian, bl)

	// NOTE(eteran): this is faster, but is it really a good idea?
	bs := (*(*[BlockSize]byte)(unsafe.Pointer(bl)))[:]
	_, err := w.WriteAt(bs, off)
	return err
}

func (l *Ledger) AddObject(eventType int64, payload Encodable) (int64, error) {

	b, err := payload.Encode()
	if err != nil {
		return -1, err
	}

	return l.Add(eventType, b)
}

func (l *Ledger) Validate() error {
	l.lock.RLock()
	defer l.lock.RUnlock()

	parentHash := l.header.Seed

	bl := block{}
	index := int64(0)
	for {
		err := readBlockAt(l.store, &bl, HeaderSize+index*BlockSize)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return err
			}
			return nil
		}

		event, err := l.toEvent(&bl)
		if err != nil {
			return err
		}

		if parentHash != event.Parent {
			return errors.New("invalid hash chain")
		}

		buf := &bytes.Buffer{}
		binary.Write(buf, binary.LittleEndian, parentHash)
		binary.Write(buf, binary.LittleEndian, event.Payload[:event.Size])
		hash := xxhash.Sum64(buf.Bytes())

		if hash != event.Hash {
			return errors.New("invalid hash chain")
		}

		parentHash = hash
		index++
	}

	// TODO(eteran): check that LastId and LastHash are also correct
}

func (l *Ledger) Add(eventType int64, payload []byte) (int64, error) {

	if eventType < 0 {
		return -1, errors.New("invalid event type")
	}

	l.lock.Lock()
	defer l.lock.Unlock()

	if err := readHeader(l.store, l.header); err != nil {
		return -1, err
	}
	parentHash := l.header.LastHash
	parentId := l.header.LastId
	nextId := parentId + 1

	buf := bytes.NewBuffer(make([]byte, 0, 8+len(payload)))
	binary.Write(buf, binary.LittleEndian, parentHash)
	binary.Write(buf, binary.LittleEndian, payload)
	hash := xxhash.Sum64(buf.Bytes())

	bl := block{
		Base: blockBase{
			Id:   nextId,
			Size: int64(len(payload)),
			Type: BlockInline | uint64(eventType),
		},
	}

	bl.Base.Parent = parentHash
	bl.Base.Hash = hash

	// if it's too big, we need to store it out of line
	if len(payload) > InlinePayloadSize {

		// write the large file payload first
		if err := readHeaderLFS(l.lfs, l.largeHeader); err != nil {
			return -1, err
		}

		off := LFSHeaderSize + l.largeHeader.Size
		if _, err := l.lfs.WriteAt(payload, off); err != nil {
			return -1, err
		}

		l.largeHeader.Size += int64(len(payload))
		writeHeaderLFS(l.lfs, l.largeHeader)

		// adjust the block metadata
		bl.Base.Type = BlockLarge | uint64(eventType)
		binary.LittleEndian.PutUint64(bl.Payload[0:8], uint64(off))
	} else {
		copy(bl.Payload[:], payload)
	}

	if err := writeBlockAt(l.store, &bl, HeaderSize+parentId*BlockSize); err != nil {
		return -1, err
	}

	// update the last hash
	l.header.LastHash = bl.Base.Hash
	l.header.LastId = bl.Base.Id
	if err := writeHeader(l.store, l.header); err != nil {
		return -1, err
	}

	if len(l.subscribers) != 0 {
		event, err := l.toEvent(&bl)
		if err != nil {
			return -1, err
		}

		l.events <- event
	}
	return bl.Base.Id, nil
}

func (l *Ledger) Get(index int64) (*Event, error) {
	l.lock.RLock()
	defer l.lock.RUnlock()

	bl := block{}
	if err := readBlockAt(l.store, &bl, HeaderSize+index*BlockSize); err != nil {
		return nil, err
	}

	return l.toEvent(&bl)
}

func (l *Ledger) GetSince(index int64, f func(*Event) error) error {
	l.lock.RLock()
	defer l.lock.RUnlock()

	bl := block{}
	for {
		err := readBlockAt(l.store, &bl, HeaderSize+index*BlockSize)
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return err
			}
			return nil
		}

		event, err := l.toEvent(&bl)
		if err != nil {
			return err
		}

		if err := f(event); err != nil {
			return err
		}
		index++
	}
}

func (l *Ledger) toEvent(bl *block) (*Event, error) {
	event := &Event{
		Id:      bl.Base.Id,
		Size:    bl.Base.Size,
		Type:    bl.Base.Type & 0x7fffffffffffffff,
		Parent:  bl.Base.Parent,
		Hash:    bl.Base.Hash,
		Payload: bl.Payload[:],
	}

	if bl.Base.Type&BlockLarge != 0 {
		if err := l.loadLargeData(event, bl); err != nil {
			return nil, err
		}
	} else {
		event.Payload = bl.Payload[:bl.Base.Size]
	}

	return event, nil
}

func (l *Ledger) loadLargeData(event *Event, bl *block) error {
	off := int64(binary.LittleEndian.Uint64(bl.Payload[0:8]))
	size := bl.Base.Size

	event.Payload = make([]byte, size)

	_, err := l.lfs.ReadAt(event.Payload, off)
	return err
}
