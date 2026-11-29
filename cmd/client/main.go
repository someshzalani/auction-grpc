package main

import (
	"context"
	"errors"
	"io"
	"log"
	"time"

	pb "auction-grpc/gen/go/auction/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func main() {
	conn, err := grpc.NewClient("localhost:50051", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer conn.Close()

	client := pb.NewAuctionServiceClient(conn)

	// 1. Unary RPC: Create an auction with a 5s deadline
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	created, err := client.CreateAuction(ctx, &pb.CreateAuctionRequest{
		ItemName:           "Mechanical Keyboard",
		StartingPriceCents: 10000, // $100.00
		DurationSeconds:    30,
	})
	if err != nil {
		log.Fatalf("CreateAuction failed: %v", err)
	}
	auctionID := created.GetAuction().GetId()
	log.Printf("Created: %+v", created.GetAuction())

	// 2. Server Streaming RPC: Watch live bids in a goroutine
	watchCtx, cancelWatch := context.WithCancel(context.Background())
	defer cancelWatch()

	stream, err := client.WatchAuction(watchCtx, &pb.WatchAuctionRequest{AuctionId: auctionID})
	if err != nil {
		log.Fatalf("WatchAuction failed: %v", err)
	}

	go func() {
		for {
			event, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				if status.Code(err) == codes.Canceled {
					log.Println("[WATCH STREAM] Closed by client")
					return
				}
				log.Printf("[WATCH STREAM] Error: %v", err)
				return
			}
			log.Printf("[WATCH STREAM] New high bid by %s: $%.2f", event.GetBidderId(), float64(event.GetAmountCents())/100)
		}
	}()

	time.Sleep(200 * time.Millisecond)

	// 3. Unary RPC with Metadata: Place valid bids
	bids := []struct {
		bidder string
		amount int64
	}{
		{"alice", 12000},
		{"bob", 15000},
		{"alice", 14000}, // Should fail with FailedPrecondition
	}

	for i, b := range bids {
		bidCtx := metadata.AppendToOutgoingContext(context.Background(), "x-request-id", time.Now().Format("150405.000"))
		bidCtx, bidCancel := context.WithTimeout(bidCtx, 2*time.Second)

		_, err := client.PlaceBid(bidCtx, &pb.PlaceBidRequest{
			AuctionId:   auctionID,
			BidderId:    b.bidder,
			AmountCents: b.amount,
		})
		bidCancel()

		if err != nil {
			st, _ := status.FromError(err)
			log.Printf("Bid #%d (%s -> %d) rejected as expected: code=%s msg=%q", i+1, b.bidder, b.amount, st.Code(), st.Message())
		} else {
			log.Printf("Bid #%d (%s -> %d) accepted", i+1, b.bidder, b.amount)
		}
		time.Sleep(300 * time.Millisecond)
	}

	cancelWatch()
	time.Sleep(200 * time.Millisecond)
}
