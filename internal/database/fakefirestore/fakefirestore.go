// Package fakefirestore is an in-process fake Firestore gRPC server that lets
// the real Firestore SDK run in unit tests without the emulator. It is
// test-only and may be imported only from _test.go files (the metricstest
// convention). It imports no package of this module, so tests in the database
// package can import it without an import cycle.
package fakefirestore

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"cloud.google.com/go/firestore"
	"cloud.google.com/go/firestore/apiv1/firestorepb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const project = "fake-project"

// RPC names a Firestore gRPC method the fake implements.
type RPC string

const (
	// RPCBatchGetDocuments is what DocumentRef.Get issues.
	RPCBatchGetDocuments RPC = "BatchGetDocuments"
	// RPCRunQuery is what Documents(ctx).GetAll issues.
	RPCRunQuery RPC = "RunQuery"
	// RPCCommit is what Create, Update and Delete issue.
	RPCCommit RPC = "Commit"
	// RPCListen is what Snapshots issues.
	RPCListen RPC = "Listen"
)

// Server is the fake Firestore server. All of its state sits behind one mutex.
type Server struct {
	firestorepb.UnimplementedFirestoreServer

	mu     sync.Mutex
	docs   map[string]*firestorepb.Document
	fail   map[RPC]codes.Code
	delay  map[RPC]time.Duration
	calls  map[RPC]int
	addr   string
	server *grpc.Server
}

// Start listens on 127.0.0.1:0, serves a fake Firestore there and points the SDK
// at it by setting FIRESTORE_EMULATOR_HOST for the test. Because of t.Setenv the
// calling test must not be parallel. The server is stopped on test cleanup.
func Start(t testing.TB) *Server {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &Server{
		docs:   map[string]*firestorepb.Document{},
		fail:   map[RPC]codes.Code{},
		delay:  map[RPC]time.Duration{},
		calls:  map[RPC]int{},
		addr:   lis.Addr().String(),
		server: grpc.NewServer(),
	}
	firestorepb.RegisterFirestoreServer(s.server, s)
	go func() { _ = s.server.Serve(lis) }()
	t.Setenv("FIRESTORE_EMULATOR_HOST", s.addr)
	t.Cleanup(s.server.Stop)
	return s
}

// Client returns a real Firestore SDK client for the named database, dialing the
// fake. It is closed on test cleanup.
func (s *Server) Client(t testing.TB, database string) *firestore.Client {
	t.Helper()
	c, err := firestore.NewClientWithDatabase(context.Background(), project, database)
	if err != nil {
		t.Fatalf("new firestore client: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// Fail makes later calls of rpc return status.Error(code, "injected"). Inject
// only codes the SDK does not retry (PermissionDenied, NotFound,
// FailedPrecondition, AlreadyExists, InvalidArgument): Unavailable,
// ResourceExhausted, Internal and DeadlineExceeded are retried for up to 60 s.
// Canceled and DeadlineExceeded come from a cancelled or expired client context
// instead.
func (s *Server) Fail(rpc RPC, code codes.Code) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[rpc] = code
}

// Delay makes later calls of rpc wait d, or until the call's context ends,
// before responding.
func (s *Server) Delay(rpc RPC, d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay[rpc] = d
}

// PutDocument stores the document projects/fake-project/databases/DATABASE/documents/COLLECTION/ID
// with CreateTime and UpdateTime set to now.
func (s *Server) PutDocument(database, collection, id string, fields map[string]*firestorepb.Value) {
	now := timestamppb.Now()
	name := docName(database, collection, id)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.docs[name] = &firestorepb.Document{Name: name, Fields: fields, CreateTime: now, UpdateTime: now}
}

// StringValue builds a string field value, used to plant undecodable documents.
func StringValue(v string) *firestorepb.Value {
	return &firestorepb.Value{ValueType: &firestorepb.Value_StringValue{StringValue: v}}
}

// Calls reports how many times rpc was invoked.
func (s *Server) Calls(rpc RPC) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[rpc]
}

func docName(database, collection, id string) string {
	return "projects/" + project + "/databases/" + database + "/documents/" + collection + "/" + id
}

// enter records the call and returns the injected failure, if any, after
// honoring the configured delay.
func (s *Server) enter(ctx context.Context, rpc RPC) error {
	s.mu.Lock()
	s.calls[rpc]++
	code, failing := s.fail[rpc]
	d := s.delay[rpc]
	s.mu.Unlock()
	if d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		}
	}
	if failing {
		return status.Error(code, "injected")
	}
	return nil
}

// BatchGetDocuments answers each requested name with the stored document or Missing.
func (s *Server) BatchGetDocuments(req *firestorepb.BatchGetDocumentsRequest, stream firestorepb.Firestore_BatchGetDocumentsServer) error {
	if err := s.enter(stream.Context(), RPCBatchGetDocuments); err != nil {
		return err
	}
	for _, name := range req.GetDocuments() {
		s.mu.Lock()
		doc, ok := s.docs[name]
		s.mu.Unlock()
		resp := &firestorepb.BatchGetDocumentsResponse{ReadTime: timestamppb.Now()}
		if ok {
			resp.Result = &firestorepb.BatchGetDocumentsResponse_Found{Found: doc}
		} else {
			resp.Result = &firestorepb.BatchGetDocumentsResponse_Missing{Missing: name}
		}
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// RunQuery streams every stored document directly under the requested collection.
func (s *Server) RunQuery(req *firestorepb.RunQueryRequest, stream firestorepb.Firestore_RunQueryServer) error {
	if err := s.enter(stream.Context(), RPCRunQuery); err != nil {
		return err
	}
	var prefix string
	if from := req.GetStructuredQuery().GetFrom(); len(from) > 0 {
		prefix = req.GetParent() + "/" + from[0].GetCollectionId() + "/"
	}
	s.mu.Lock()
	var matched []*firestorepb.Document
	for name, doc := range s.docs {
		if prefix != "" && strings.HasPrefix(name, prefix) {
			matched = append(matched, doc)
		}
	}
	s.mu.Unlock()
	if len(matched) == 0 {
		return stream.Send(&firestorepb.RunQueryResponse{ReadTime: timestamppb.Now()})
	}
	for _, doc := range matched {
		if err := stream.Send(&firestorepb.RunQueryResponse{Document: doc, ReadTime: timestamppb.Now()}); err != nil {
			return err
		}
	}
	return nil
}

// Commit returns one WriteResult with an UpdateTime per request write.
func (s *Server) Commit(ctx context.Context, req *firestorepb.CommitRequest) (*firestorepb.CommitResponse, error) {
	if err := s.enter(ctx, RPCCommit); err != nil {
		return nil, err
	}
	now := timestamppb.Now()
	results := make([]*firestorepb.WriteResult, 0, len(req.GetWrites()))
	for range req.GetWrites() {
		results = append(results, &firestorepb.WriteResult{UpdateTime: now})
	}
	return &firestorepb.CommitResponse{WriteResults: results, CommitTime: now}, nil
}

// Listen returns the injected status error after receiving the first request.
// Without an injection it blocks until the stream context ends.
func (s *Server) Listen(stream firestorepb.Firestore_ListenServer) error {
	s.mu.Lock()
	s.calls[RPCListen]++
	code, failing := s.fail[RPCListen]
	d := s.delay[RPCListen]
	s.mu.Unlock()
	if failing {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		if d > 0 {
			select {
			case <-time.After(d):
			case <-stream.Context().Done():
				return status.FromContextError(stream.Context().Err()).Err()
			}
		}
		return status.Error(code, "injected")
	}
	<-stream.Context().Done()
	return nil
}
