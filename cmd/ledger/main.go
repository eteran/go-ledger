package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/gob"
	"flag"
	"fmt"
	"ledger/pkg/ledger"
	"math/rand"
	"os"
	"runtime/pprof"
	"time"

	"golang.org/x/text/language"
	"golang.org/x/text/message"
)

const (
	EventCount     = 100000
	ExampleType    = 42
	MaxExampleSize = 512
)

type Example struct {
	NumValue int64
	StrValue string
}

func (ex Example) Encode() ([]byte, error) {
	b := bytes.Buffer{}
	enc := gob.NewEncoder(&b)
	if err := enc.Encode(ex); err != nil {
		return nil, err
	}

	return b.Bytes(), nil
}

func (ex *Example) Decode(b []byte) error {
	dec := gob.NewDecoder(bytes.NewReader(b))
	return dec.Decode(ex)
}

func RandomBase64String(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(b)
}

func RandomLenBase64String() string {
	n := rand.Intn(MaxExampleSize)
	return RandomBase64String(n)
}

func main() {

	profile := flag.String("prof", "", "profile file")
	flag.Parse()

	if *profile != "" {
		f, err := os.Create(*profile)
		if err != nil {
			panic(err)
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			panic(err)
		}
		defer pprof.StopCPUProfile()
	}

	ctx := context.Background()

	le, err := ledger.New(ctx, ".", "storage")
	if err != nil {
		panic(err)
	}

	defer le.Close()

	ex := Example{
		NumValue: 42,
		StrValue: RandomBase64String(500),
	}

	le.AddObject(ExampleType, &ex)

	err = le.GetSince(0, func(event *ledger.Event) error {

		switch event.Type {
		case ExampleType:
			q := Example{}
			err := q.Decode(event.Payload)
			if err != nil {
				return err
			}

			//fmt.Println(q)
		}

		return nil
	})

	{
		event, err := le.Get(0)
		if err != nil {
			panic(err)
		}

		switch event.Type {
		case ExampleType:
			q := Example{}
			err := q.Decode(event.Payload)
			if err != nil {
				panic(err)
			}
		}
	}

	{

		p := message.NewPrinter(language.English)
		p.Printf("Adding %d events!\n", EventCount)

		start := time.Now()
		for i := 0; i < EventCount; i++ {
			ex := Example{
				NumValue: 42,
				StrValue: RandomLenBase64String(),
			}
			le.AddObject(ExampleType, &ex)
		}
		end := time.Now()
		total := end.Sub(start)
		fmt.Println("All Events Added... ", total)
		p.Printf("Average Event Write Speed: %f/s\n", float64(EventCount)/float64(total.Seconds()))

		p.Printf("Reading all events!\n")
		start = time.Now()
		count := 0
		err = le.GetSince(0, func(event *ledger.Event) error {

			switch event.Type {
			case ExampleType:
				reader := bytes.NewReader(event.Payload)
				dec := gob.NewDecoder(reader)
				q := Example{}
				err = dec.Decode(&q)
				if err != nil {
					return err
				}

				//fmt.Println(q)
			}
			count++
			return nil
		})
		end = time.Now()
		total = end.Sub(start)
		fmt.Println("All Events Read... ", total)
		p.Printf("Average Event Read Speed: %f/s\n", float64(count)/float64(total.Seconds()))

		if err != nil {
			panic(err)
		}
	}

	fmt.Println("Validating Event Store...")
	if err = le.Validate(); err != nil {
		panic(err)
	}
	fmt.Println("All Good!")
}
