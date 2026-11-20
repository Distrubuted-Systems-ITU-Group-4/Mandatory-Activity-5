package main

import (
	"context"
	"flag"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	"auction/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const nodeTimeout time.Duration = 1 * time.Second // how long to wait for a response from another node

const forwardTimeout time.Duration = 5 * time.Second // how long to wait for a response from another node when forwarding a bid

type AuctionServer struct {
	proto.UnimplementedAuctionServer
	proto.UnimplementedReplicaServer

	lock sync.Mutex

	highestBidPerBidder map[string]int64

	highestBidderName string
	highestBidAmount  int64

	auctionEndTime time.Time

	viewedRequests map[string]proto.Outcome

	myIndex        int
	nodeAddresses  []string
	auctionClients []proto.AuctionClient
	replicaClients []proto.ReplicaClient
	deadNodes      map[int]bool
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
	var nodeIndex int
	var nodeList string
	var auctionDuration time.Duration

	flag.IntVar(&nodeIndex, "id", 0, "this node's position in the node list, starting at 0")
	flag.StringVar(&nodeList, "nodes", "localhost:5001,localhost:5002,localhost:5003", "addresses of all auction nodes, in the same order on every node")
	flag.DurationVar(&auctionDuration, "duration", 100*time.Second, "how long the auction lasts")
	flag.Parse()

	var auctionServer AuctionServer
	auctionServer.highestBidPerBidder = make(map[string]int64)
	auctionServer.highestBidderName = ""
	auctionServer.highestBidAmount = 0
	auctionServer.auctionEndTime = time.Now().Add(auctionDuration)
	auctionServer.viewedRequests = make(map[string]proto.Outcome)
	auctionServer.myIndex = nodeIndex
	auctionServer.nodeAddresses = strings.Split(nodeList, ",")
	auctionServer.deadNodes = make(map[int]bool)

	// One connection to every node. The connection to this node itself is never used.
	for otherIndex := 0; otherIndex < len(auctionServer.nodeAddresses); otherIndex++ {
		var connection *grpc.ClientConn
		var connectionError error
		connection, connectionError = grpc.NewClient(auctionServer.nodeAddresses[otherIndex], grpc.WithTransportCredentials(insecure.NewCredentials()))

		if connectionError != nil {
			log.Fatal(connectionError)
		}

		auctionServer.auctionClients = append(auctionServer.auctionClients, proto.NewAuctionClient(connection))
		auctionServer.replicaClients = append(auctionServer.replicaClients, proto.NewReplicaClient(connection))
	}

	var listenAddress string = auctionServer.nodeAddresses[nodeIndex]

	var listener net.Listener
	var listenError error
	listener, listenError = net.Listen("tcp", listenAddress)

	if listenError != nil {
		log.Fatal(listenError)
	}

	var grpcServer *grpc.Server = grpc.NewServer()
	proto.RegisterAuctionServer(grpcServer, &auctionServer)
	proto.RegisterReplicaServer(grpcServer, &auctionServer)

	var endTimeAsText string = auctionServer.auctionEndTime.Format(time.TimeOnly)
	log.Printf("Auction node %d is listening on %s. The auction ends at %s.", nodeIndex, listenAddress, endTimeAsText)

	var serveError error = grpcServer.Serve(listener)

	if serveError != nil {
		log.Fatal(serveError)
	}
}
