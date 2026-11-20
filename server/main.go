package main

import (
	"context"
	"flag"
	"log"
	"net"
	"sync"
	"time"

	"auction/proto"

	"google.golang.org/grpc"
)

type AuctionServer struct {
	proto.UnimplementedAuctionServer

	lock sync.Mutex

	highestBidPerBidder map[string]int64

	highestBidderName string
	highestBidAmount  int64

	auctionEndTime time.Time
}

func (auctionServer *AuctionServer) isAuctionOver() bool {
	var currentTime time.Time = time.Now()

	if currentTime.After(auctionServer.auctionEndTime) {
		return true
	}

	return false
}

func (auctionServer *AuctionServer) isBidderRegistered(bidderName string) bool {
	var _, bidderExists = auctionServer.highestBidPerBidder[bidderName]

	return bidderExists
}

func (auctionServer *AuctionServer) registerBidder(bidderName string) {
	auctionServer.highestBidPerBidder[bidderName] = 0
}

func (auctionServer *AuctionServer) Bid(requestContext context.Context, request *proto.BidRequest) (*proto.BidReply, error) {
	auctionServer.lock.Lock()

	var bidderName string = request.Bidder
	var bidAmount int64 = request.Amount

	if bidderName == "" {
		auctionServer.lock.Unlock()

		var reply proto.BidReply
		reply.Outcome = proto.Outcome_EXCEPTION
		return &reply, nil
	}

	if bidAmount <= 0 {
		auctionServer.lock.Unlock()

		var reply proto.BidReply
		reply.Outcome = proto.Outcome_EXCEPTION
		return &reply, nil
	}

	if auctionServer.isAuctionOver() {
		auctionServer.lock.Unlock()

		var reply proto.BidReply
		reply.Outcome = proto.Outcome_FAIL
		return &reply, nil
	}

	if auctionServer.isBidderRegistered(bidderName) == false {
		auctionServer.registerBidder(bidderName)
	}

	if bidAmount <= auctionServer.highestBidAmount {
		auctionServer.lock.Unlock()

		var reply proto.BidReply
		reply.Outcome = proto.Outcome_FAIL
		return &reply, nil
	}

	var previousBidFromThisBidder int64 = auctionServer.highestBidPerBidder[bidderName]

	if bidAmount <= previousBidFromThisBidder {
		auctionServer.lock.Unlock()

		var reply proto.BidReply
		reply.Outcome = proto.Outcome_FAIL
		return &reply, nil
	}

	auctionServer.highestBidPerBidder[bidderName] = bidAmount
	auctionServer.highestBidderName = bidderName
	auctionServer.highestBidAmount = bidAmount

	auctionServer.lock.Unlock()

	var reply proto.BidReply
	reply.Outcome = proto.Outcome_SUCCESS
	return &reply, nil
}

func (auctionServer *AuctionServer) Result(requestContext context.Context, request *proto.ResultRequest) (*proto.ResultReply, error) {
	auctionServer.lock.Lock()

	var reply proto.ResultReply
	reply.Over = auctionServer.isAuctionOver()
	reply.Bidder = auctionServer.highestBidderName
	reply.Amount = auctionServer.highestBidAmount

	auctionServer.lock.Unlock()

	return &reply, nil
}

func main() {
	var listenAddress string
	var auctionDuration time.Duration

	flag.StringVar(&listenAddress, "port", ":5000", "the address this node listens on")
	flag.DurationVar(&auctionDuration, "duration", 100*time.Second, "how long the auction lasts")
	flag.Parse()

	var listener net.Listener
	var listenError error
	listener, listenError = net.Listen("tcp", listenAddress)

	if listenError != nil {
		log.Fatal(listenError)
	}

	var auctionServer AuctionServer
	auctionServer.highestBidPerBidder = make(map[string]int64)
	auctionServer.highestBidderName = ""
	auctionServer.highestBidAmount = 0
	auctionServer.auctionEndTime = time.Now().Add(auctionDuration)

	var grpcServer *grpc.Server = grpc.NewServer()
	proto.RegisterAuctionServer(grpcServer, &auctionServer)

	var endTimeAsText string = auctionServer.auctionEndTime.Format(time.TimeOnly)
	log.Printf("Auction node is listening on %s. The auction ends at %s.", listenAddress, endTimeAsText)

	var serveError error = grpcServer.Serve(listener)

	if serveError != nil {
		log.Fatal(serveError)
	}
}
