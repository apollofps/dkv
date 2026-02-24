package api

import (
	"context"
	"fmt"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/apollo/dkv/internal/store"
	kvpb "github.com/apollo/dkv/proto/kvpb"
)

// GRPCServer implements kvpb.KVServiceServer.
type GRPCServer struct {
	kvpb.UnimplementedKVServiceServer
	kv *store.KVStore
}

// NewGRPCServer creates a GRPCServer.
func NewGRPCServer(kv *store.KVStore) *GRPCServer {
	return &GRPCServer{kv: kv}
}

func (g *GRPCServer) Put(ctx context.Context, req *kvpb.PutRequest) (*kvpb.PutResponse, error) {
	if err := g.kv.Put(ctx, req.Key, req.Value); err != nil {
		return &kvpb.PutResponse{Ok: false, Error: err.Error()}, grpcErr(err)
	}
	return &kvpb.PutResponse{Ok: true}, nil
}

func (g *GRPCServer) Get(ctx context.Context, req *kvpb.GetRequest) (*kvpb.GetResponse, error) {
	if req.Strong {
		val, found, err := g.kv.GetStrong(ctx, req.Key)
		if err != nil {
			return nil, grpcErr(err)
		}
		return &kvpb.GetResponse{Value: val, Found: found}, nil
	}
	val, found := g.kv.GetEventual(req.Key)
	return &kvpb.GetResponse{Value: val, Found: found}, nil
}

func (g *GRPCServer) Delete(ctx context.Context, req *kvpb.DeleteRequest) (*kvpb.DeleteResponse, error) {
	if err := g.kv.Delete(ctx, req.Key); err != nil {
		return &kvpb.DeleteResponse{Ok: false, Error: err.Error()}, grpcErr(err)
	}
	return &kvpb.DeleteResponse{Ok: true}, nil
}

func (g *GRPCServer) CompareAndSwap(ctx context.Context, req *kvpb.CASRequest) (*kvpb.CASResponse, error) {
	if err := g.kv.CAS(ctx, req.Key, req.Expected, req.Value); err != nil {
		return &kvpb.CASResponse{Ok: false, Error: err.Error()}, grpcErr(err)
	}
	return &kvpb.CASResponse{Ok: true}, nil
}

func (g *GRPCServer) List(req *kvpb.ListRequest, stream kvpb.KVService_ListServer) error {
	keys := g.kv.List(req.Prefix)
	for _, key := range keys {
		val, _ := g.kv.GetEventual(key)
		if err := stream.Send(&kvpb.ListItem{Key: key, Value: val}); err != nil {
			return err
		}
	}
	return nil
}

func (g *GRPCServer) Health(ctx context.Context, _ *kvpb.HealthRequest) (*kvpb.HealthResponse, error) {
	return &kvpb.HealthResponse{
		NodeId:      g.kv.NodeID(),
		RaftState:   g.kv.RaftState().String(),
		RaftTerm:    g.kv.RaftTerm(),
		CommitIndex: g.kv.CommitIndex(),
		LeaderAddr:  g.kv.LeaderAddr(),
		PeersCount:  uint32(g.kv.PeersCount()),
	}, nil
}

// grpcErr maps domain errors to gRPC status codes.
func grpcErr(err error) error {
	if err == nil {
		return nil
	}
	msg := err.Error()
	switch msg {
	case "cas mismatch":
		return status.Error(codes.FailedPrecondition, msg)
	case "no known leader":
		return status.Error(codes.Unavailable, msg)
	}
	// forward errors from the leader are already gRPC status errors
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Internal, fmt.Sprintf("internal: %v", err))
}
