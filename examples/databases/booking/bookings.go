package main

import (
	"encoding/json"
	"fmt"
)

// Request is what a client asked for. It goes into the ledger before anybody
// decides about it, and each replica decides when it comes to it there.
type Request struct {
	// Made up for each request, so that the replica that wrote it knows it again.
	ID   string `json:"id"`
	Seat string `json:"seat"`
	// Who gets the seat, or nobody.
	Name string `json:"name"`
	// At most one condition: that the seat is free, that this name has it, or that
	// its last change has this version.
	Free    bool   `json:"free,omitempty"`
	Has     string `json:"has,omitempty"`
	Version uint64 `json:"version,omitempty"`
}

// Booking says who has a seat, and which entry of the ledger gave it to them.
type Booking struct {
	Name    string `json:"name"`
	Version uint64 `json:"version"`
}

// Decision is what came of a request: whether it was granted, and who has the
// seat after it.
type Decision struct {
	Granted bool
	Booking Booking
}

// Bookings is the sum of the ledger's entries through Index. It uses nothing else,
// no clock and no random number, or the replicas would decide differently.
type Bookings struct {
	Index uint64             `json:"index"`
	Seats map[string]Booking `json:"seats"`
}

// apply decides about the request in an entry.
func (b *Bookings) apply(entry Entry) (id string, decision Decision, err error) {
	if entry.Index != b.Index+1 {
		return "", decision, fmt.Errorf("entry %d follows %d", entry.Index, b.Index)
	}
	b.Index = entry.Index
	if entry.Kind != "data" {
		return "", decision, nil
	}
	var request Request
	if json.Unmarshal(entry.Data, &request) != nil {
		// Somebody else wrote this, such as an operator. Every replica skips it.
		return "", decision, nil
	}
	seat := request.Seat
	before := b.Seats[seat]
	switch {
	case !request.met(before):
		return request.ID, Decision{false, before}, nil
	case request.Free && before.Name != "":
		// A client that lost the answer asks again for what it has.
	case request.Name == "":
		delete(b.Seats, seat)
	default:
		b.Seats[seat] = Booking{request.Name, entry.Index}
	}
	return request.ID, Decision{true, b.Seats[seat]}, nil
}

// met says whether the seat is as the request expects. Whoever has the seat can
// book it again, and whoever gave it back can do that again.
func (r Request) met(before Booking) bool {
	switch {
	case r.Free:
		return before.Name == "" || before.Name == r.Name
	case r.Has != "":
		return before.Name == "" || before.Name == r.Has
	case r.Version != 0:
		return before.Version == r.Version
	}
	return true
}
