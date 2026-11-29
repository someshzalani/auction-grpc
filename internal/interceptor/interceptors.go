package interceptor

import (
	"context"
	"log"
	"runtime/debug"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func authorize(ctx context.Context, fullMethod string) error {
	// Allow read-only auction watching without a write token
	if fullMethod == "/auction.v1.AuctionService/WatchAuction" {
		return nil
	}

	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return status.Error(codes.Unauthenticated, "missing metadata")
	}

	tokens := md.Get("x-auth-token")
	if len(tokens) == 0 || tokens[0] != "dev-secret-token" {
		return status.Error(codes.Unauthenticated, "invalid or missing x-auth-token")
	}
	return nil
}

func UnaryLoggingAndRecovery() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		start := time.Now()

		defer func() {
			if r := recover(); r != nil {
				log.Printf("PANIC in unary %s: %v\n%s", info.FullMethod, r, debug.Stack())
				err = status.Errorf(codes.Internal, "internal server error")
			}
		}()

		if err = authorize(ctx, info.FullMethod); err != nil {
			log.Printf("UNARY %s code=%s duration=%s", info.FullMethod, status.Code(err), time.Since(start))
			return nil, err
		}

		resp, err = handler(ctx, req)
		log.Printf("UNARY %s code=%s duration=%s", info.FullMethod, status.Code(err), time.Since(start))
		return resp, err
	}
}

type wrappedServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (w *wrappedServerStream) Context() context.Context {
	return w.ctx
}

func StreamLoggingAndRecovery() grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) (err error) {
		start := time.Now()

		defer func() {
			if r := recover(); r != nil {
				log.Printf("PANIC in stream %s: %v\n%s", info.FullMethod, r, debug.Stack())
				err = status.Errorf(codes.Internal, "internal stream error")
			}
		}()

		if err = authorize(ss.Context(), info.FullMethod); err != nil {
			log.Printf("STREAM %s code=%s duration=%s", info.FullMethod, status.Code(err), time.Since(start))
			return err
		}

		err = handler(srv, &wrappedServerStream{ServerStream: ss, ctx: ss.Context()})
		log.Printf("STREAM %s code=%s duration=%s", info.FullMethod, status.Code(err), time.Since(start))
		return err
	}
}
