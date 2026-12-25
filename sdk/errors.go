package ripwinkle

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Error is a failure that the engine recorded: of a step, an HTTP call, a
// child run, a wait or a whole run. Return your own from a step to give it a
// code that workflow code can test for with errors.Is.
type Error struct {
	Step    string `json:"-"` // name of the command that failed, if any
	Code    string `json:"code"`
	Message string `json:"message"`

	// The position that failed and the first one after it, for a later retry.
	// next is 0 if no position failed.
	seq, next int
}

var (
	// ErrCancelled is returned by every command that has no result when the
	// run is cancelled or passes its deadline. Return it: compensations run
	// after the workflow function has returned.
	ErrCancelled = &Error{Code: "cancelled", Message: "the run is cancelled"}
	// ErrTimeout is returned by WaitSignal.
	ErrTimeout = &Error{Code: "signal_timeout", Message: "no signal in time"}
	// ErrOutcomeUnknown means that an effect may or may not have happened.
	ErrOutcomeUnknown = &Error{Code: "outcome_unknown", Message: "the effect may have happened"}
)

func (e *Error) Error() string {
	s := e.Message
	if s == "" {
		s = e.Code
	}
	if e.Step != "" {
		s = e.Step + ": " + s
	}
	return s
}

// Is matches a target that has only a code by that code.
func (e *Error) Is(target error) bool {
	t, ok := target.(*Error)
	return ok && t.Step == "" && t.next == 0 && t.Code == e.Code
}

type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// Permanent marks an error that trying again cannot fix, so the step fails at
// once.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanent{err}
}

type continueAsNew struct{ input any }

func (continueAsNew) Error() string { return "continue as new" }

// ContinueAsNew, returned from a workflow function, ends the run and starts a
// new one of the same workflow with an empty history. It is refused while the
// run has unfinished children or completed steps with a compensation.
func ContinueAsNew(input any) error { return continueAsNew{input} }

// APIError is a request that the server refused.
type APIError struct {
	Status  int    `json:"-"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *APIError) Error() string { return fmt.Sprintf("ripwinkle: %s: %s", e.Code, e.Message) }

func apiCode(err error) string {
	var e *APIError
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

const (
	maxPayload = 1 << 20 // of the server
	maxMessage = 8 << 10
)

// failure is err as the engine stores it.
func failure(err error) *Error {
	f := &Error{Code: "error", Message: err.Error()}
	var e *Error
	if errors.As(err, &e) && e.Code != "" {
		f.Code = e.Code
	}
	if len(f.Message) > maxMessage {
		f.Message = f.Message[:maxMessage]
	}
	return f
}

// encode returns v as JSON that fits in one payload.
func encode(v any) (json.RawMessage, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, Permanent(&Error{Code: "invalid_json", Message: err.Error()})
	}
	if len(raw) > maxPayload {
		return nil, Permanent(&Error{Code: "too_large", Message: "the value is over 1 MiB"})
	}
	return raw, nil
}

// failedAt calls visit for every failed position that err is made of.
func failedAt(err error, visit func(*Error)) {
	if e, ok := err.(*Error); ok && e.next > 0 {
		visit(e)
	}
	switch e := err.(type) {
	case interface{ Unwrap() error }:
		failedAt(e.Unwrap(), visit)
	case interface{ Unwrap() []error }:
		for _, err := range e.Unwrap() {
			failedAt(err, visit)
		}
	}
}
