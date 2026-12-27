package stream_test

import (
	"bytes"
	"io"
	"sync"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
)

// Two readers call RangeRead on one FileStream at different offsets. Each
// call may grow the HybridCache (ensureCache -> CopyFromN -> GrowTo) while the
// other reads through it (ReadAt on the cache). Run with -race.
//
// withLock=false is the base behaviour; withLock=true serialises the calls
// with a mutex around RangeRead and the reads, as the HybridCache contract
// requires.
func h3ConcurrentRangeRead(t *testing.T, withLock bool) {
	const size = 1 << 20
	data := bytes.Repeat([]byte("0123456789abcdef"), size/16)
	prevMax := conf.MaxBlockLimit
	prevAuto := conf.AutoMemoryLimit
	t.Cleanup(func() {
		conf.MaxBlockLimit = prevMax
		conf.AutoMemoryLimit = prevAuto
	})
	conf.MaxBlockLimit = 32 << 10
	conf.AutoMemoryLimit = 0

	fs := &stream.FileStream{
		Obj:    &model.Object{Size: int64(len(data))},
		Reader: io.NopCloser(bytes.NewReader(data)),
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for off := int64(g) * 64 << 10; off < int64(len(data)); off += 96 << 10 {
				r := http_range.Range{Start: off, Length: 32 << 10}
				if withLock {
					mu.Lock()
				}
				rd, err := fs.RangeRead(r)
				var got []byte
				if err == nil {
					got, err = io.ReadAll(rd)
				}
				if withLock {
					mu.Unlock()
				}
				if err != nil {
					errs <- err
					return
				}
				if !bytes.Equal(got, data[off:off+int64(len(got))]) {
					errs <- io.ErrUnexpectedEOF
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent RangeRead: %v", err)
	}
}

func TestH3ConcurrentRangeReadUnlocked(t *testing.T) { h3ConcurrentRangeRead(t, false) }

func TestH3ConcurrentRangeReadLocked(t *testing.T) { h3ConcurrentRangeRead(t, true) }
