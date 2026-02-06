package ledger_test

import (
	"context"
	"encoding/base64"
	"ledger/pkg/ledger"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

func randomBase64String(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(b)
}

func TestBasics(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	le.Add(42, []byte("Hello World"))

	event, err := le.Get(0)
	require.NoError(t, err)
	require.NotNil(t, event)
	require.EqualValues(t, 1, event.Id)
	require.EqualValues(t, event.Type, 42)
	require.Equal(t, []byte("Hello World"), event.Payload)
}

func TestSequence(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	le.Add(41, []byte("Hello World"))
	le.Add(42, []byte("This is a test"))
	le.Add(43, []byte("Foo"))
	le.Add(44, []byte("Bar"))

	index := 0
	le.GetSince(0, func(event *ledger.Event) error {

		require.NotNil(t, event)
		require.EqualValues(t, index+1, event.Id)

		switch event.Id {
		case 1:
			require.EqualValues(t, event.Type, 41)
			require.Equal(t, []byte("Hello World"), event.Payload)
		case 2:
			require.EqualValues(t, event.Type, 42)
			require.Equal(t, []byte("This is a test"), event.Payload)
		case 3:
			require.EqualValues(t, event.Type, 43)
			require.Equal(t, []byte("Foo"), event.Payload)
		case 4:
			require.EqualValues(t, event.Type, 44)
			require.Equal(t, []byte("Bar"), event.Payload)
		}

		index++
		return nil
	})
}

func TestLarge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	str := randomBase64String(4096)

	le.Add(9000, []byte(str))

	event, err := le.Get(0)
	require.NoError(t, err)
	require.NotNil(t, event)
	require.EqualValues(t, 1, event.Id)
	require.EqualValues(t, event.Type, 9000)
	require.Equal(t, []byte(str), event.Payload)
}

func TestSequenceLarge(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	str1 := randomBase64String(4096)
	str2 := randomBase64String(8192)
	str3 := randomBase64String(2048)
	str4 := randomBase64String(1024)

	le.Add(41, []byte(str1))
	le.Add(42, []byte(str2))
	le.Add(43, []byte(str3))
	le.Add(44, []byte(str4))

	index := 0
	le.GetSince(0, func(event *ledger.Event) error {

		require.NotNil(t, event)
		require.EqualValues(t, index+1, event.Id)

		switch event.Id {
		case 1:
			require.EqualValues(t, event.Type, 41)
			require.Equal(t, []byte(str1), event.Payload)
		case 2:
			require.EqualValues(t, event.Type, 42)
			require.Equal(t, []byte(str2), event.Payload)
		case 3:
			require.EqualValues(t, event.Type, 43)
			require.Equal(t, []byte(str3), event.Payload)
		case 4:
			require.EqualValues(t, event.Type, 44)
			require.Equal(t, []byte(str4), event.Payload)
		}

		index++
		return nil
	})
}

func TestSequenceMixed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	str1 := randomBase64String(40)
	str2 := randomBase64String(8192)
	str3 := randomBase64String(20)
	str4 := randomBase64String(1024)

	le.Add(41, []byte(str1))
	le.Add(42, []byte(str2))
	le.Add(43, []byte(str3))
	le.Add(44, []byte(str4))

	index := 0
	le.GetSince(0, func(event *ledger.Event) error {

		require.NotNil(t, event)
		require.EqualValues(t, index+1, event.Id)

		switch event.Id {
		case 1:
			require.EqualValues(t, event.Type, 41)
			require.Equal(t, []byte(str1), event.Payload)
		case 2:
			require.EqualValues(t, event.Type, 42)
			require.Equal(t, []byte(str2), event.Payload)
		case 3:
			require.EqualValues(t, event.Type, 43)
			require.Equal(t, []byte(str3), event.Payload)
		case 4:
			require.EqualValues(t, event.Type, 44)
			require.Equal(t, []byte(str4), event.Payload)
		}

		index++
		return nil
	})
}

func TestSequenceGetMid(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	le, err := ledger.New(ctx, t.TempDir(), "storage")

	require.NoError(t, err)
	require.NotNil(t, le)

	defer le.Close()

	n1, _ := le.Add(41, []byte("Hello World"))
	n2, _ := le.Add(42, []byte("This is a test"))
	n3, _ := le.Add(43, []byte("Foo"))
	n4, _ := le.Add(44, []byte("Bar"))

	le.GetSince(2, func(event *ledger.Event) error {

		require.NotNil(t, event)

		switch event.Id {
		case n1:
			require.EqualValues(t, n1, event.Id)
			require.EqualValues(t, event.Type, 41)
			require.Equal(t, []byte("Hello World"), event.Payload)
		case n2:
			require.EqualValues(t, n2, event.Id)
			require.EqualValues(t, event.Type, 42)
			require.Equal(t, []byte("This is a test"), event.Payload)
		case n3:
			require.EqualValues(t, n3, event.Id)
			require.EqualValues(t, event.Type, 43)
			require.Equal(t, []byte("Foo"), event.Payload)
		case n4:
			require.EqualValues(t, n4, event.Id)
			require.EqualValues(t, event.Type, 44)
			require.Equal(t, []byte("Bar"), event.Payload)
		}

		return nil
	})
}

func BenchmarkAdd(b *testing.B) {

	ctx := context.Background()
	le, err := ledger.New(ctx, b.TempDir(), "storage")

	require.NoError(b, err)
	require.NotNil(b, le)

	defer le.Close()

	for i := 0; i < b.N; i++ {
		le.Add(42, []byte("Hello World"))
	}
}

func BenchmarkAddLarge(b *testing.B) {

	ctx := context.Background()
	le, err := ledger.New(ctx, b.TempDir(), "storage")

	require.NoError(b, err)
	require.NotNil(b, le)

	defer le.Close()

	str := randomBase64String(4096)

	for i := 0; i < b.N; i++ {
		le.Add(42, []byte(str))
	}
}
