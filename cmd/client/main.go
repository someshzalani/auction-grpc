package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"os"
	"sync"
	"time"

	pb "auction-grpc/gen/go/auction/v1"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func authedCtx(parent context.Context) context.Context {
	return metadata.AppendToOutgoingContext(parent, "x-auth-token", "dev-secret-token")
}

func main() {
	certPool := x509.NewCertPool()
	caPEM, err := os.ReadFile("certs/server.crt")
	if err != nil {
		log.Fatalf("failed to read server cert: %v", err)
	}
	if !certPool.AppendCertsFromPEM(caPEM) {
		log.Fatalf("failed to append server cert to pool")
	}
	creds := credentials.NewTLS(&tls.Config{
		RootCAs:    certPool,
		ServerName: "localhost",
	})

	retryPolicy := `{
		"methodConfig": [{
			"name": [{"service": "auction.v1.AuctionService"}],
			"waitForReady": true,
			"retryPolicy": {
				"maxAttempts": 3,
				"initialBackoff": "0.1s",
				"maxBackoff": "1s",
				"backoffMultiplier": 2,
				"retryableStatusCodes": ["UNAVAILABLE"]
			}
		}]
	}`

	conn, err := grpc.NewClient(
		"localhost:50051",
		grpc.WithTransportCredentials(creds),
		grpc.WithDefaultServiceConfig(retryPolicy),
	)
	if err != nil {
		log.Fatalf("failed to create client: %v", err)
	}
	defer conn.Close()

	client := pb.NewAuctionServiceClient(conn)

	// 1. Create auction
	ctx, cancel := context.WithTimeout(authedCtx(context.Background()), 5*time.Second)
	defer cancel()

	created, err := client.CreateAuction(ctx, &pb.CreateAuctionRequest{
		ItemName:           "Custom Keycap Set",
		StartingPriceCents: 5000,
		DurationSeconds:    60,
	})
	if err != nil {
		log.Fatalf("CreateAuction failed: %v", err)
	}
	auctionID := created.GetAuction().GetId()
	log.Printf("Created auction %s at $%.2f", auctionID, float64(created.GetAuction().GetCurrentPriceCents())/100)

	// 2. Client Streaming: BatchPlaceBids
	batchCtx, batchCancel := context.WithTimeout(authedCtx(context.Background()), 5*time.Second)
	defer batchCancel()

	batchStream, err := client.BatchPlaceBids(batchCtx)
	if err != nil {
		log.Fatalf("BatchPlaceBids failed: %v", err)
	}

	batchBids := []*pb.PlaceBidRequest{
		{AuctionId: auctionID, BidderId: "alice", AmountCents: 6000},
		{AuctionId: auctionID, BidderId: "bob", AmountCents: 5500}, // rejected: lower than 6000
		{AuctionId: auctionID, BidderId: "bob", AmountCents: 7500},
	}

	for _, b := range batchBids {
		if err := batchStream.Send(b); err != nil {
			log.Fatalf("batch send error: %v", err)
		}
	}

	summary, err := batchStream.CloseAndRecv()
	if err != nil {
		log.Fatalf("CloseAndRecv error: %v", err)
	}
	log.Printf("Batch summary: accepted=%d rejected=%d final=$%.2f leader=%s reasons=%v",
		summary.GetAcceptedCount(),
		summary.GetRejectedCount(),
		float64(summary.GetFinalPriceCents())/100,
		summary.GetHighestBidder(),
		summary.GetRejectionReasons(),
	)

	// 3. Bidirectional Streaming: BiddingSession
	bidiCtx, bidiCancel := context.WithTimeout(authedCtx(context.Background()), 5*time.Second)
	defer bidiCancel()

	bidiStream, err := client.BiddingSession(bidiCtx)
	if err != nil {
		log.Fatalf("BiddingSession failed: %v", err)
	}

	var recvWG sync.WaitGroup
	recvWG.Add(1)
	go func() {
		defer recvWG.Done()
		for {
			ev, err := bidiStream.Recv()
			if errors.Is(err, io.EOF) {
				return
			}
			if err != nil {
				st, _ := status.FromError(err)
				log.Printf("[BIDI RECV] closed/err: code=%s msg=%q", st.Code(), st.Message())
				return
			}
			log.Printf("[BIDI RECV] auction=%s bidder=%s price=$%.2f",
				ev.GetAuctionId(), ev.GetBidderId(), float64(ev.GetAmountCents())/100)
		}
	}()

	liveBids := []*pb.PlaceBidRequest{
		{AuctionId: auctionID, BidderId: "alice", AmountCents: 8500},
		{AuctionId: auctionID, BidderId: "charlie", AmountCents: 9500},
	}
	for _, b := range liveBids {
		if err := bidiStream.Send(b); err != nil {
			log.Fatalf("bidi send error: %v", err)
		}
		time.Sleep(150 * time.Millisecond)
	}

	// Signal half-close on the send side so server sees io.EOF
	if err := bidiStream.CloseSend(); err != nil {
		log.Fatalf("CloseSend error: %v", err)
	}
	recvWG.Wait()
}
