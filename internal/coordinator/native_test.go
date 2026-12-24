package coordinator

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/samuelho-dev/coordinator/internal/wire"
)

func TestNativeReverseSnapshotAndEOF(t *testing.T) {
	ref := wire.SessionRef{MachineID: "machine", Harness: "omp", NativeSessionID: "session"}
	results := make(chan wire.ConnectorResult, 1)
	announces := make(chan wire.ConnectorAnnounce, 4)
	var polls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer r.Body.Close()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/connector/announce":
			var a wire.ConnectorAnnounce
			_ = json.NewDecoder(r.Body).Decode(&a)
			announces <- a
			_ = json.NewEncoder(w).Encode(wire.ConnectorAccepted{Accepted: true})
		case "/connector/poll":
			requests := []wire.InspectionRequest{}
			if polls.Add(1) == 1 {
				requests = append(requests, wire.InspectionRequest{RequestID: "request", Ref: ref})
			}
			_ = json.NewEncoder(w).Encode(wire.ConnectorPollResult{Requests: requests})
		case "/connector/result":
			var result wire.ConnectorResult
			_ = json.NewDecoder(r.Body).Decode(&result)
			results <- result
			_ = json.NewEncoder(w).Encode(wire.ConnectorAccepted{Accepted: true})
		default:
			_ = json.NewEncoder(w).Encode(wire.ConnectorAccepted{Accepted: true})
		}
	}))
	defer server.Close()
	cfg := Config{ConnectorConfig: wire.ConnectorConfig{InspectorURL: server.URL, APIToken: "abcdefghijklmnop"}, MachineID: "machine"}
	hostReader, hostWriter := io.Pipe()
	childReader, childWriter := io.Pipe()
	defer childReader.Close()
	done := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() { done <- RunNative(ctx, cfg, "omp", os.Getppid(), hostReader, childWriter) }()
	send := json.NewEncoder(hostWriter)
	snapshot := wire.NativeSnapshot{Harness: "omp", NativeSessionID: "session", CWD: "/", IsIdle: true}
	if e := send.Encode(wire.NativeMessage{Version: 1, Method: "update", Snapshot: &snapshot}); e != nil {
		t.Fatal(e)
	}
	messages := make(chan wire.NativeMessage, 1)
	go func() {
		scanner := bufio.NewScanner(childReader)
		for scanner.Scan() {
			var m wire.NativeMessage
			if json.Unmarshal(scanner.Bytes(), &m) == nil && m.Method == "snapshot" {
				messages <- m
			}
		}
	}()
	select {
	case request := <-messages:
		if request.Ref == nil || *request.Ref != ref || request.ID == "" {
			t.Fatal("invalid reverse request")
		}
		snapshot.Model = &wire.SessionModel{Provider: "native", ID: "fresh-model"}
		if e := send.Encode(wire.NativeMessage{Version: 1, ID: request.ID, Method: "snapshot", Snapshot: &snapshot}); e != nil {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal("no reverse request")
	}
	select {
	case result := <-results:
		var item wire.SessionInspection
		if e := json.Unmarshal(result.Observation, &item); e != nil || item.Presence.Model == nil || item.Presence.Model.ID != "fresh-model" {
			t.Fatalf("getter refresh missing: %s", result.Observation)
		}
	case <-ctx.Done():
		t.Fatal("no inspection result")
	}
	<-announces
	snapshot.NativeSessionID = "next"
	if e := send.Encode(wire.NativeMessage{Version: 1, Method: "update", Snapshot: &snapshot}); e != nil {
		t.Fatal(e)
	}
	select {
	case a := <-announces:
		if len(a.Sessions) != 1 || a.Sessions[0].Ref.NativeSessionID != "next" {
			t.Fatal("session switch not announced")
		}
	case <-ctx.Done():
		t.Fatal("session switch timed out")
	}
	_ = hostWriter.Close()
	select {
	case e := <-done:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("EOF did not stop host")
	}
}

// An agent picks a recipient from this list, so every live main session must be in it, even behind more subagents than one server page holds.
func TestNativeListIsOneCompleteDirectory(t *testing.T) {
	const token = "pagination-token-12345"
	hash := sha256.Sum256([]byte(token))
	principal := wire.InspectorPrincipal{ID: "owner", Owner: "owner", TokenHash: hex.EncodeToString(hash[:])}
	reg, err := NewRegistry(wire.InspectorConfig{Principals: []wire.InspectorPrincipal{principal}})
	if err != nil {
		t.Fatal(err)
	}
	defer reg.Close()
	sessions := []wire.SessionPresence{}
	for i := range 110 {
		sessions = append(sessions, wire.SessionPresence{Ref: wire.SessionRef{MachineID: "machine", Harness: "omp", NativeSessionID: fmt.Sprintf("m-sub-%03d", i), NativeAgentID: "Task"}, Agent: &wire.SessionAgent{Kind: "sub", Name: "task"}, ObservedAt: 1})
	}
	for id, at := range map[string]float64{"a-first": 1, "z-last": 2} {
		sessions = append(sessions, wire.SessionPresence{Ref: wire.SessionRef{MachineID: "machine", Harness: "omp", NativeSessionID: id, NativeAgentID: "Main"}, Agent: &wire.SessionAgent{Kind: "main", Name: "main"}, Label: "title of " + id, LastActivityAt: &at, ObservedAt: 1, Processes: []wire.ProcessIdentity{{PID: 1, StartIdentity: "x", Ownership: "shared"}}})
	}
	if _, err := reg.Announce(principal, wire.ConnectorAnnounce{ConnectorID: "connector", Incarnation: "first", MachineID: "machine", Sessions: sessions}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(Handler(reg))
	defer server.Close()
	in, input := io.Pipe()
	output, out := io.Pipe()
	defer input.Close()
	defer output.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunNative(ctx, Config{ConnectorConfig: wire.ConnectorConfig{InspectorURL: server.URL, APIToken: token}, MachineID: "machine"}, "pi", os.Getppid(), in, out)
	}()
	frames := make(chan wire.NativeMessage, 4)
	go func() {
		scanner := bufio.NewScanner(output)
		for scanner.Scan() {
			var frame wire.NativeMessage
			if json.Unmarshal(scanner.Bytes(), &frame) == nil && frame.ID != "" {
				frames <- frame
			}
		}
	}()
	if err := json.NewEncoder(input).Encode(wire.NativeMessage{Version: 1, ID: "list", Method: "list", Input: &wire.SessionDirectoryInput{}}); err != nil {
		t.Fatal(err)
	}
	select {
	case frame := <-frames:
		var result wire.SessionListOutput
		if frame.Error != nil || json.Unmarshal(frame.Result, &result) != nil {
			t.Fatalf("invalid list: %+v", frame)
		}
		if len(result.Sessions) != 2 || result.NextCursor != nil || len(result.Machines) != 1 {
			t.Fatalf("list is not the two main sessions: %+v", result)
		}
		if result.Sessions[0].Label != "title of z-last" || result.Sessions[1].Label != "title of a-first" {
			t.Fatalf("list is not ordered by activity: %+v", result.Sessions)
		}
		if result.Sessions[0].Ref.NativeAgentID != "Main" || result.Sessions[0].Processes != nil || result.Sessions[0].Connection != nil {
			t.Fatalf("entry lost its ref or kept plumbing: %+v", result.Sessions[0])
		}
	case <-ctx.Done():
		t.Fatal("native list did not respond")
	}
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestNativeReplyExplainsDisabledMessaging(t *testing.T) {
	in, input := io.Pipe()
	output, out := io.Pipe()
	defer output.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- RunNative(ctx, Config{ConnectorConfig: wire.ConnectorConfig{InspectorURL: "http://127.0.0.1:1", APIToken: "disabled-token-12345"}, MachineID: "machine"}, "omp", os.Getppid(), in, out)
	}()
	if err := json.NewEncoder(input).Encode(wire.NativeMessage{Version: 1, ID: "reply", Method: "message.reply", Reply: &wire.MessageReplyParams{ReplyID: "message", Text: "hi"}}); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(output)
	var reply *wire.NativeError
	for reply == nil && scanner.Scan() {
		var frame wire.NativeMessage
		if json.Unmarshal(scanner.Bytes(), &frame) == nil && frame.ID == "reply" {
			reply = frame.Error
			if reply == nil {
				t.Fatal("reply succeeded with messaging disabled")
			}
		}
	}
	if reply == nil || !strings.Contains(reply.Message, `set "messaging": true`) {
		t.Fatalf("reply error does not explain disabled messaging: %+v", reply)
	}
	input.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
