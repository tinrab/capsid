// booking is a service that books seats, and never gives one seat to two people.
//
//	PUT /seats/SEAT/NAME      books the seat, or answers 409 if somebody else has it
//	DELETE /seats/SEAT/NAME   gives it back, if NAME has it
//	GET /seats/SEAT           who has it, or 404
//	GET /seats                all seats that are taken, as JSON
//
// It runs as several replicas that all take requests. Each writes them to a
// ledger, whose order decides who was first. 503 says that nothing was done, and
// 504 that nobody knows; every request can be sent again.
//
// With BOOKING_CHECK=1, it also answers the requests of `capsid check`.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	// Less than the clients of the service wait.
	requestTimeout = 1500 * time.Millisecond
	retryDelay     = 50 * time.Millisecond
	snapshotEvery  = 1000
)

// Service is one replica: its copy of the bookings, and the clients that wait for
// a decision.
type Service struct {
	ledger *Ledger

	mu       sync.Mutex
	bookings Bookings
	// Closed and replaced after each change of the bookings.
	changed chan struct{}
	waiting map[string]chan Decision
}

func newID() string {
	id := make([]byte, 16)
	rand.Read(id)
	return fmt.Sprintf("%x-%x-%x-%x-%x", id[:4], id[4:6], id[6:8], id[8:10], id[10:])
}

// follow applies the ledger's entries as they come.
func (s *Service) follow(ctx context.Context) {
	for ctx.Err() == nil {
		if err := s.step(ctx); err != nil {
			log.Print(err)
			time.Sleep(retryDelay)
		}
	}
}

func (s *Service) step(ctx context.Context) error {
	// Only this goroutine writes the bookings, so it can read them without the lock.
	before := s.bookings.Index
	page, err := s.ledger.read(ctx, before+1)
	if err != nil {
		return err
	}
	if page.Trimmed != nil {
		return s.restore(ctx)
	}
	s.mu.Lock()
	for _, entry := range page.Entries {
		id, decision, err := s.bookings.apply(entry)
		if err != nil {
			// A replica that skips an entry would have other bookings than the rest.
			log.Fatal(err)
		}
		if waiting, ok := s.waiting[id]; ok {
			waiting <- decision
			delete(s.waiting, id)
		}
	}
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	if index := s.bookings.Index; index/snapshotEvery > before/snapshotEvery {
		data, err := json.Marshal(s.bookings)
		if err != nil {
			return err
		}
		go func() {
			// Another replica can have stored a newer one, which is as good.
			if err := s.ledger.storeSnapshot(ctx, index, data); err != nil {
				log.Print(err)
			}
		}()
	}
	return nil
}

func (s *Service) restore(ctx context.Context) error {
	data, err := s.ledger.latestSnapshot(ctx)
	if err != nil {
		return err
	}
	var bookings Bookings
	if err := json.Unmarshal(data, &bookings); err != nil {
		return err
	}
	s.mu.Lock()
	s.bookings = bookings
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
	return nil
}

// catchUp returns once this replica has every booking that was confirmed before
// the call, at whichever replica.
func (s *Service) catchUp(ctx context.Context) error {
	next, err := s.ledger.next(ctx)
	if err != nil {
		return err
	}
	for {
		s.mu.Lock()
		index, changed := s.bookings.Index, s.changed
		s.mu.Unlock()
		if index+1 >= next {
			return nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// decide writes the request to the ledger, and waits until this replica comes to
// it there.
func (s *Service) decide(ctx context.Context, request Request) (Decision, error) {
	request.ID = newID()
	data, err := json.Marshal(request)
	if err != nil {
		return Decision{}, err
	}
	decided := make(chan Decision, 1)
	s.mu.Lock()
	s.waiting[request.ID] = decided
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.waiting, request.ID)
		s.mu.Unlock()
	}()
	if err := s.ledger.append(ctx, data); errors.Is(err, errNotWritten) {
		return Decision{}, err
	}
	// After any other error, the entry may still turn up.
	select {
	case decision := <-decided:
		return decision, nil
	case <-ctx.Done():
		return Decision{}, ctx.Err()
	}
}

// change answers a request that changes who has a seat.
func (s *Service) change(w http.ResponseWriter, r *http.Request, request Request, refused int) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	decision, err := s.decide(ctx, request)
	switch {
	case errors.Is(err, errNotWritten):
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	case err != nil:
		http.Error(w, "nobody knows whether this was done: ask again", http.StatusGatewayTimeout)
	case !decision.Granted:
		http.Error(w, "taken by "+decision.Booking.Name, refused)
	default:
		w.Header().Set("etag", fmt.Sprintf("%q", strconv.FormatUint(decision.Booking.Version, 10)))
		io.WriteString(w, decision.Booking.Name)
	}
}

// look answers a request that only reads, from bookings that aren't old.
func (s *Service) look(w http.ResponseWriter, r *http.Request, answer func(map[string]Booking)) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	if err := s.catchUp(ctx); err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	answer(s.bookings.Seats)
}

func (s *Service) book(w http.ResponseWriter, r *http.Request) {
	request := Request{Seat: r.PathValue("seat"), Name: r.PathValue("name"), Free: true}
	s.change(w, r, request, http.StatusConflict)
}

func (s *Service) giveBack(w http.ResponseWriter, r *http.Request) {
	request := Request{Seat: r.PathValue("seat"), Has: r.PathValue("name")}
	s.change(w, r, request, http.StatusConflict)
}

func (s *Service) who(w http.ResponseWriter, r *http.Request) {
	s.look(w, r, func(seats map[string]Booking) {
		booking, taken := seats[r.PathValue("seat")]
		if !taken {
			http.Error(w, "the seat is free", http.StatusNotFound)
			return
		}
		w.Header().Set("etag", fmt.Sprintf("%q", strconv.FormatUint(booking.Version, 10)))
		io.WriteString(w, booking.Name)
	})
}

func (s *Service) all(w http.ResponseWriter, r *http.Request) {
	s.look(w, r, func(seats map[string]Booking) { json.NewEncoder(w).Encode(seats) })
}

// checked answers `capsid check`, which writes any value to a key or removes it,
// with the conditions of HTTP. To this service, a key is a seat, and a value a
// name.
func (s *Service) checked(w http.ResponseWriter, r *http.Request) {
	name, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	request := Request{Seat: r.PathValue("seat"), Name: string(name)}
	request.Free = r.Header.Get("if-none-match") == "*"
	if match := strings.Trim(r.Header.Get("if-match"), `"`); match != "" {
		if request.Version, err = strconv.ParseUint(match, 10, 64); err != nil {
			http.Error(w, "the key has another version", http.StatusPreconditionFailed)
			return
		}
	}
	s.change(w, r, request, http.StatusPreconditionFailed)
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	service := &Service{
		ledger:   openLedger("booking"),
		bookings: Bookings{Seats: map[string]Booking{}},
		changed:  make(chan struct{}),
		waiting:  map[string]chan Decision{},
	}
	go service.follow(context.Background())

	routes := http.NewServeMux()
	routes.HandleFunc("GET /health", func(http.ResponseWriter, *http.Request) {})
	routes.HandleFunc("GET /seats", service.all)
	routes.HandleFunc("GET /seats/{seat}", service.who)
	routes.HandleFunc("PUT /seats/{seat}/{name}", service.book)
	routes.HandleFunc("DELETE /seats/{seat}/{name}", service.giveBack)
	if os.Getenv("BOOKING_CHECK") == "1" {
		routes.HandleFunc("GET /kv/{seat}", service.who)
		routes.HandleFunc("PUT /kv/{seat}", service.checked)
		routes.HandleFunc("DELETE /kv/{seat}", service.checked)
	}
	server := &http.Server{Addr: ":8080", Handler: routes}
	go func() {
		// The requests that are under way still get their answers.
		<-ctx.Done()
		server.Shutdown(context.Background())
	}()
	if err := server.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
