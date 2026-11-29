package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	pb "auction-grpc/gen/go/auction/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/reflection"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type auctionRecord struct {
	data        *pb.Auction
	subscribers map[chan *pb.BidEvent]struct{}
}

type auctionServer struct {
	pb.UnimplementedAuctionServiceServer
	mu       sync.RWMutex
	auctions map[string]*auctionRecord
	seq      int
}

func newAuctionServer() *auctionServer {
	return &auctionServer{
		auctions: make(map[string]*auctionRecord),
	}
}

func (s *auctionServer) CreateAuction(ctx context.Context, req *pb.CreateAuctionRequest) (*pb.CreateAuctionResponse, error) {
	if req.GetItemName() == "" {
		return nil, status.Error(codes.InvalidArgument, "item_name is required")
	}
	if req.GetStartingPriceCents() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "starting_price_cents must be > 0")
	}
	duration := req.GetDurationSeconds()
	if duration <= 0 {
		duration = 60
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.seq++
	id := fmt.Sprintf("auc-%d", s.seq)
	auction := &pb.Auction{
		Id:                id,
		ItemName:          req.GetItemName(),
		CurrentPriceCents: req.GetStartingPriceCents(),
		Status:            pb.AuctionStatus_AUCTION_STATUS_OPEN,
		EndsAt:            timestamppb.New(time.Now().Add(time.Duration(duration) * time.Second)),
	}

	s.auctions[id] = &auctionRecord{
		data:        auction,
		subscribers: make(map[chan *pb.BidEvent]struct{}),
	}

	log.Printf("Created auction %s (%s) starting at %d cents", id, auction.ItemName, auction.CurrentPriceCents)
	return &pb.CreateAuctionResponse{Auction: auction}, nil
}

func (s *auctionServer) PlaceBid(ctx context.Context, req *pb.PlaceBidRequest) (*pb.PlaceBidResponse, error) {
	// Read incoming metadata (e.g., request-id) to practice gRPC headers
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if reqIDs := md.Get("x-request-id"); len(reqIDs) > 0 {
			log.Printf("PlaceBid x-request-id=%s", reqIDs[0])
		}
	}

	if req.GetAuctionId() == "" || req.GetBidderId() == "" {
		return nil, status.Error(codes.InvalidArgument, "auction_id and bidder_id are required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.auctions[req.GetAuctionId()]
	if !exists {
		return nil, status.Errorf(codes.NotFound, "auction %q not found", req.GetAuctionId())
	}

	if time.Now().After(rec.data.GetEndsAt().AsTime()) {
		rec.data.Status = pb.AuctionStatus_AUCTION_STATUS_CLOSED
		return nil, status.Error(codes.FailedPrecondition, "auction has already ended")
	}

	if req.GetAmountCents() <= rec.data.GetCurrentPriceCents() {
		return nil, status.Errorf(
			codes.FailedPrecondition,
			"bid %d must be higher than current price %d",
			req.GetAmountCents(),
			rec.data.GetCurrentPriceCents(),
		)
	}

	rec.data.CurrentPriceCents = req.GetAmountCents()
	rec.data.HighestBidder = req.GetBidderId()

	event := &pb.BidEvent{
		AuctionId:   rec.data.GetId(),
		BidderId:    req.GetBidderId(),
		AmountCents: req.GetAmountCents(),
		PlacedAt:    timestamppb.Now(),
	}

	// Non-blocking broadcast to live watchers
	for ch := range rec.subscribers {
		select {
		case ch <- event:
		default:
			// Slow consumer dropped; interview talking point on backpressure
		}
	}

	return &pb.PlaceBidResponse{Auction: rec.data}, nil
}

func (s *auctionServer) WatchAuction(req *pb.WatchAuctionRequest, stream grpc.ServerStreamingServer[pb.BidEvent]) error {
	s.mu.Lock()
	rec, exists := s.auctions[req.GetAuctionId()]
	if !exists {
		s.mu.Unlock()
		return status.Errorf(codes.NotFound, "auction %q not found", req.GetAuctionId())
	}

	ch := make(chan *pb.BidEvent, 16)
	rec.subscribers[ch] = struct{}{}
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		delete(rec.subscribers, ch)
		close(ch)
		s.mu.Unlock()
		log.Printf("Watcher disconnected from %s", req.GetAuctionId())
	}()

	ctx := stream.Context()
	for {
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case event := <-ch:
			if err := stream.Send(event); err != nil {
				return err
			}
		}
	}
}

func main() {
	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer()
	pb.RegisterAuctionServiceServer(grpcServer, newAuctionServer())

	// Enable server reflection for grpcurl / Postman debugging
	reflection.Register(grpcServer)

	log.Println("gRPC server listening on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
