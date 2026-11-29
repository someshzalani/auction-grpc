package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	pb "auction-grpc/gen/go/auction/v1"
	"auction-grpc/internal/interceptor"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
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

func (s *auctionServer) tryApplyBid(req *pb.PlaceBidRequest) (*pb.Auction, *pb.BidEvent, error) {
	if req.GetAuctionId() == "" || req.GetBidderId() == "" {
		return nil, nil, status.Error(codes.InvalidArgument, "auction_id and bidder_id are required")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	rec, exists := s.auctions[req.GetAuctionId()]
	if !exists {
		return nil, nil, status.Errorf(codes.NotFound, "auction %q not found", req.GetAuctionId())
	}

	if time.Now().After(rec.data.GetEndsAt().AsTime()) {
		rec.data.Status = pb.AuctionStatus_AUCTION_STATUS_CLOSED
		return nil, nil, status.Error(codes.FailedPrecondition, "auction has already ended")
	}

	if req.GetAmountCents() <= rec.data.GetCurrentPriceCents() {
		return nil, nil, status.Errorf(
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

	for ch := range rec.subscribers {
		select {
		case ch <- event:
		default:
		}
	}

	return rec.data, event, nil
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

	return &pb.CreateAuctionResponse{Auction: auction}, nil
}

func (s *auctionServer) PlaceBid(ctx context.Context, req *pb.PlaceBidRequest) (*pb.PlaceBidResponse, error) {
	if md, ok := metadata.FromIncomingContext(ctx); ok {
		if reqIDs := md.Get("x-request-id"); len(reqIDs) > 0 {
			log.Printf("PlaceBid x-request-id=%s", reqIDs[0])
		}
	}

	updated, _, err := s.tryApplyBid(req)
	if err != nil {
		return nil, err
	}
	return &pb.PlaceBidResponse{Auction: updated}, nil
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

func (s *auctionServer) BatchPlaceBids(stream grpc.ClientStreamingServer[pb.PlaceBidRequest, pb.BatchPlaceBidsResponse]) error {
	var accepted, rejected int32
	var reasons []string
	var lastAuctionID string

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}

		lastAuctionID = req.GetAuctionId()
		if _, _, bidErr := s.tryApplyBid(req); bidErr != nil {
			rejected++
			reasons = append(reasons, fmt.Sprintf("%s (%d): %v", req.GetBidderId(), req.GetAmountCents(), bidErr))
			continue
		}
		accepted++
	}

	var finalPrice int64
	var highestBidder string
	if lastAuctionID != "" {
		s.mu.RLock()
		if rec, ok := s.auctions[lastAuctionID]; ok {
			finalPrice = rec.data.GetCurrentPriceCents()
			highestBidder = rec.data.GetHighestBidder()
		}
		s.mu.RUnlock()
	}

	return stream.SendAndClose(&pb.BatchPlaceBidsResponse{
		AcceptedCount:    accepted,
		RejectedCount:    rejected,
		FinalPriceCents:  finalPrice,
		HighestBidder:    highestBidder,
		RejectionReasons: reasons,
	})
}

func (s *auctionServer) BiddingSession(stream grpc.BidiStreamingServer[pb.PlaceBidRequest, pb.BidEvent]) error {
	ctx := stream.Context()
	sendMu := &sync.Mutex{}

	// Subscribe to a watched auction if the first bid arrives with an auction_id
	var subscribedAuctionID string
	var subCh chan *pb.BidEvent
	var subOnce sync.Once
	var wg sync.WaitGroup

	subscribe := func(auctionID string) {
		subOnce.Do(func() {
			s.mu.Lock()
			rec, exists := s.auctions[auctionID]
			if exists {
				subscribedAuctionID = auctionID
				subCh = make(chan *pb.BidEvent, 16)
				rec.subscribers[subCh] = struct{}{}
			}
			s.mu.Unlock()

			if subCh != nil {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-ctx.Done():
							return
						case ev, ok := <-subCh:
							if !ok {
								return
							}
							sendMu.Lock()
							sendErr := stream.Send(ev)
							sendMu.Unlock()
							if sendErr != nil {
								return
							}
						}
					}
				}()
			}
		})
	}

	defer func() {
		if subscribedAuctionID != "" && subCh != nil {
			s.mu.Lock()
			if rec, ok := s.auctions[subscribedAuctionID]; ok {
				delete(rec.subscribers, subCh)
			}
			close(subCh)
			s.mu.Unlock()
		}
		wg.Wait()
	}()

	for {
		req, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}

		subscribe(req.GetAuctionId())

		_, event, bidErr := s.tryApplyBid(req)
		if bidErr != nil {
			// Send back a status error on the stream or log; here we return if fatal, or continue on business rejection
			if status.Code(bidErr) == codes.NotFound || status.Code(bidErr) == codes.InvalidArgument {
				return bidErr
			}
			continue
		}

		sendMu.Lock()
		sendErr := stream.Send(event)
		sendMu.Unlock()
		if sendErr != nil {
			return sendErr
		}
	}
}

func main() {
	cert, err := tls.LoadX509KeyPair("certs/server.crt", "certs/server.key")
	if err != nil {
		log.Fatalf("failed to load TLS key pair: %v", err)
	}
	creds := credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	grpcServer := grpc.NewServer(
		grpc.Creds(creds),
		grpc.UnaryInterceptor(interceptor.UnaryLoggingAndRecovery()),
		grpc.StreamInterceptor(interceptor.StreamLoggingAndRecovery()),
	)
	pb.RegisterAuctionServiceServer(grpcServer, newAuctionServer())
	reflection.Register(grpcServer)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Println("gRPC TLS server listening on :50051")
		if err := grpcServer.Serve(lis); err != nil {
			log.Fatalf("failed to serve: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("Shutdown signal received, stopping gracefully...")
	grpcServer.GracefulStop()
	log.Println("Server stopped cleanly")
}
