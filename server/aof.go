package server

import (
	"bufio"
	"errors"
	"io"
	"log"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/b17w1z4rd/respd/resp"
	"github.com/b17w1z4rd/respd/store"
)

// aof is an append-only file of RESP-encoded write commands.
type aof struct {
	path  string
	f     *os.File
	w     *bufio.Writer
	fsync string
	size  int64
	dirty bool
}

func openAOF(path, fsync string) (*aof, error) {
	if fsync == "" {
		fsync = "everysec"
	}
	if fsync != "always" && fsync != "everysec" && fsync != "no" {
		return nil, errors.New("aof fsync must be always, everysec or no")
	}
	return &aof{path: path, fsync: fsync}, nil
}

// replay feeds every command in the file to apply, then opens the file for
// appending. A truncated final command (crash mid-write) is cut off, the
// same behaviour as `redis-check-aof --fix`.
func (a *aof) replay(apply func([][]byte)) (int, error) {
	n := 0
	var good int64
	if f, err := os.Open(a.path); err == nil {
		cr := &countingReader{r: f}
		r := resp.NewReader(cr)
		for {
			args, err := r.ReadCommand()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					log.Printf("respd: AOF truncated after %d commands (%v); discarding tail", n, err)
				}
				break
			}
			apply(args)
			n++
			good = cr.n - int64(r.Buffered())
		}
		f.Close()
	} else if !os.IsNotExist(err) {
		return 0, err
	}
	f, err := os.OpenFile(a.path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return 0, err
	}
	if err := f.Truncate(good); err != nil {
		return 0, err
	}
	if _, err := f.Seek(good, io.SeekStart); err != nil {
		return 0, err
	}
	a.f, a.w, a.size = f, bufio.NewWriter(f), good
	return n, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

func (a *aof) append(b []byte) {
	a.w.Write(b)
	a.size += int64(len(b))
	a.dirty = true
	// Flush to the kernel before replying so a process crash loses nothing;
	// fsync policy decides what a *machine* crash can lose.
	if err := a.w.Flush(); err != nil {
		log.Printf("respd: AOF write failed: %v", err)
	}
	if a.fsync == "always" {
		a.f.Sync()
		a.dirty = false
	}
}

func (a *aof) syncIfEverysec() {
	if a.fsync == "everysec" && a.dirty {
		a.f.Sync()
		a.dirty = false
	}
}

func (a *aof) close() {
	a.w.Flush()
	a.f.Sync()
	a.f.Close()
}

// rewrite compacts the log to the minimal command set that rebuilds the
// current dataset, then atomically swaps it in.
func (a *aof) rewrite(db *store.Store) error {
	tmp := a.path + ".rewrite"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	w := bufio.NewWriter(f)
	var size int64
	emit := func(args ...string) {
		b := make([][]byte, len(args))
		for i, s := range args {
			b[i] = []byte(s)
		}
		enc := resp.EncodeCommand(b)
		w.Write(enc)
		size += int64(len(enc))
	}
	nowMs := time.Now().UnixMilli()
	db.Iterate(func(k string, v *store.Value, at int64, hasTTL bool) {
		if hasTTL && at <= nowMs {
			return
		}
		switch v.Kind {
		case store.KString:
			emit("SET", k, string(v.Str))
		case store.KList:
			args := []string{"RPUSH", k}
			for _, it := range v.List {
				args = append(args, string(it))
			}
			emit(args...)
		case store.KHash:
			args := []string{"HSET", k}
			fields := make([]string, 0, len(v.Hash))
			for f := range v.Hash {
				fields = append(fields, f)
			}
			sort.Strings(fields)
			for _, f := range fields {
				args = append(args, f, string(v.Hash[f]))
			}
			emit(args...)
		case store.KSet:
			args := []string{"SADD", k}
			for m := range v.Set {
				args = append(args, m)
			}
			emit(args...)
		}
		if hasTTL {
			emit("PEXPIREAT", k, strconv.FormatInt(at, 10))
		}
	})
	if err := w.Flush(); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	a.w.Flush()
	a.f.Close()
	if err := os.Rename(tmp, a.path); err != nil {
		return err
	}
	nf, err := os.OpenFile(a.path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	a.f, a.w, a.size, a.dirty = nf, bufio.NewWriter(nf), size, false
	return nil
}
