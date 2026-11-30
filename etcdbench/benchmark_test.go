package etcdbench

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"
)

func TestRetryStopsWhenAnyMemberAlreadyExited(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	exited := make(chan struct{})
	close(exited)
	members := []member{{name: "starting"}, {name: "failed", done: exited}}
	attempts := 0
	err := retry(ctx, func(ctx context.Context) error {
		attempts++
		_, _, err := currentLeader(ctx, &http.Client{}, members)
		return err
	})
	if !errors.Is(err, errMemberExited) || attempts != 1 {
		t.Fatalf("got %v after %d attempts, want an immediate exit error", err, attempts)
	}
}
