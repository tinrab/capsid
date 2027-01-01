package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"
)

// Ledger is one ledger of Capsid, over the HTTP API that every sandbox has at
// this address.
type Ledger struct{ url string }

func openLedger(name string) *Ledger {
	return &Ledger{"http://127.0.0.1:7377/v1/ledgers/" + name}
}

// Longer than the longest wait for new entries.
var client = &http.Client{Timeout: 30 * time.Second}

// Entry is one entry of the ledger, whose data is a Request.
type Entry struct {
	Index uint64 `json:"index"`
	Kind  string `json:"kind"`
	Data  []byte `json:"-"`
}

// Page is some entries that follow each other. Trimmed is set if the first of them
// is gone, and a snapshot has to take its place.
type Page struct {
	Trimmed *struct{} `json:"trimmed"`
	Entries []Entry   `json:"entries"`
}

var errNotWritten = errors.New("the ledger didn't take the entry")

func (l *Ledger) call(ctx context.Context, method, path string, body []byte) ([]byte, http.Header, error) {
	request, err := http.NewRequestWithContext(ctx, method, l.url+path, bytes.NewReader(body))
	if err != nil {
		return nil, nil, err
	}
	if method != http.MethodGet {
		request.Header.Set("x-capsid-request-id", newID())
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return nil, nil, err
	}
	if response.StatusCode >= 300 {
		var failure struct {
			Done   string `json:"done"`
			Reason string `json:"reason"`
		}
		json.Unmarshal(data, &failure)
		err := fmt.Errorf("the ledger answers %d: %s", response.StatusCode, failure.Reason)
		if failure.Done == "no" {
			err = errors.Join(errNotWritten, err)
		}
		return nil, nil, err
	}
	return data, response.Header, nil
}

// append adds an entry. After every error but errNotWritten, the entry may be in
// the ledger.
func (l *Ledger) append(ctx context.Context, data []byte) error {
	_, _, err := l.call(ctx, http.MethodPost, "/entries", data)
	return err
}

// next is the index that the next entry gets, which most of the workers with a
// copy of the ledger confirm.
func (l *Ledger) next(ctx context.Context) (uint64, error) {
	data, _, err := l.call(ctx, http.MethodGet, "/tail", nil)
	if err != nil {
		return 0, err
	}
	var tail struct {
		Next uint64 `json:"next"`
	}
	return tail.Next, json.Unmarshal(data, &tail)
}

// read returns the entries from an index on, and waits for the first one.
func (l *Ledger) read(ctx context.Context, from uint64) (Page, error) {
	var page Page
	path := fmt.Sprintf("/entries?from=%d&wait_ms=20000", from)
	data, _, err := l.call(ctx, http.MethodGet, path, nil)
	if err != nil {
		return page, err
	}
	// The answer is a list of frames: what the page has, and then each entry.
	header, data, err := frame(data)
	if err != nil {
		return page, err
	}
	if err := json.Unmarshal(header, &page); err != nil {
		return page, err
	}
	for i := range page.Entries {
		if page.Entries[i].Data, data, err = frame(data); err != nil {
			return page, err
		}
	}
	return page, nil
}

// frame cuts the first frame off, which begins with its length in four bytes.
func frame(data []byte) (first, rest []byte, err error) {
	if len(data) < 4 || uint64(len(data)-4) < uint64(binary.BigEndian.Uint32(data)) {
		return nil, nil, io.ErrUnexpectedEOF
	}
	end := 4 + int(binary.BigEndian.Uint32(data))
	return data[4:end], data[end:], nil
}

func (l *Ledger) latestSnapshot(ctx context.Context) ([]byte, error) {
	data, _, err := l.call(ctx, http.MethodGet, "/snapshots/latest", nil)
	return data, err
}

// storeSnapshot stores the bookings as they are after an entry, and removes the
// entries that aren't needed then.
func (l *Ledger) storeSnapshot(ctx context.Context, index uint64, data []byte) error {
	at := strconv.FormatUint(index, 10)
	if _, _, err := l.call(ctx, http.MethodPut, "/snapshots/"+at, data); err != nil {
		return err
	}
	_, _, err := l.call(ctx, http.MethodPost, "/trim?through="+at, nil)
	return err
}
