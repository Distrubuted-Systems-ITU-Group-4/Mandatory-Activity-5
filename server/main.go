package main

import (
	"context"
	"flag"
	"fmt"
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

// How long to wait for the leader when forwarding a request. The worst case for one request is
// forwardTimeout (dead leader) + nodeTimeout (ping) + forwarding to the new leader. That must
// stay below the client's requestTimeout in client/main.go.
const forwardTimeout time.Duration = 2 * time.Second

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
	for {
		auctionServer.lock.Lock()

		var leaderIndex int = auctionServer.currentLeader()

		if leaderIndex == auctionServer.myIndex {
			var requestKey string = fmt.Sprintf("%s:%d", request.Bidder, request.RequestId)

			var outcome, alreadySeen = auctionServer.viewedRequests[requestKey]

			if alreadySeen == false {
				outcome = auctionServer.applyBid(request.Bidder, request.Amount)
				auctionServer.viewedRequests[requestKey] = outcome

				log.Printf("Bid of %d from %s: %s", request.Amount, request.Bidder, outcome)

				auctionServer.replicateToBackups()
			}

			auctionServer.lock.Unlock()

			var reply proto.BidReply
			reply.Outcome = outcome
			return &reply, nil
		}

		auctionServer.lock.Unlock()

		// If the client has given up, stop. It will retry at another node.
		if requestContext.Err() != nil {
			return nil, requestContext.Err()
		}

		// Derived from the client's context, so forwarding stops when the client stops waiting.
		var forwardContext context.Context
		var cancelForward context.CancelFunc
		forwardContext, cancelForward = context.WithTimeout(requestContext, forwardTimeout)

		var reply, forwardError = auctionServer.auctionClients[leaderIndex].Bid(forwardContext, request)

		cancelForward()

		if forwardError == nil {
			return reply, nil
		}

		// The client gave up, not the leader, so do not suspect the leader.
		if requestContext.Err() != nil {
			return nil, requestContext.Err()
		}

		// If the leader did not answer, it has probably crashed. Mark it as dead and try again.
		auctionServer.markDeadIfCrashed(leaderIndex)
	}
}

// The bidding rules. Only the leader calls this, and it must hold the lock.
func (auctionServer *AuctionServer) applyBid(bidderName string, bidAmount int64) proto.Outcome {
	if bidderName == "" {
		return proto.Outcome_EXCEPTION
	}

	if bidAmount <= 0 {
		return proto.Outcome_EXCEPTION
	}

	if auctionServer.isAuctionOver() {
		return proto.Outcome_FAIL
	}

	if auctionServer.isBidderRegistered(bidderName) == false {
		auctionServer.registerBidder(bidderName)
	}

	if bidAmount <= auctionServer.highestBidAmount {
		return proto.Outcome_FAIL
	}

	var previousBidFromThisBidder int64 = auctionServer.highestBidPerBidder[bidderName]

	if bidAmount <= previousBidFromThisBidder {
		return proto.Outcome_FAIL
	}

	auctionServer.highestBidPerBidder[bidderName] = bidAmount
	auctionServer.highestBidderName = bidderName
	auctionServer.highestBidAmount = bidAmount

	return proto.Outcome_SUCCESS
}

func (auctionServer *AuctionServer) Result(requestContext context.Context, request *proto.ResultRequest) (*proto.ResultReply, error) {
	for {
		auctionServer.lock.Lock()

		var leaderIndex int = auctionServer.currentLeader()

		if leaderIndex == auctionServer.myIndex {
			var reply proto.ResultReply
			reply.Over = auctionServer.isAuctionOver()
			reply.Bidder = auctionServer.highestBidderName
			reply.Amount = auctionServer.highestBidAmount

			auctionServer.lock.Unlock()

			return &reply, nil
		}

		auctionServer.lock.Unlock()

		if requestContext.Err() != nil {
			return nil, requestContext.Err()
		}

		var forwardContext context.Context
		var cancelForward context.CancelFunc
		forwardContext, cancelForward = context.WithTimeout(requestContext, forwardTimeout)

		var reply, forwardError = auctionServer.auctionClients[leaderIndex].Result(forwardContext, request)

		cancelForward()

		if forwardError == nil {
			return reply, nil
		}

		if requestContext.Err() != nil {
			return nil, requestContext.Err()
		}

		auctionServer.markDeadIfCrashed(leaderIndex)
	}
}

func (auctionServer *AuctionServer) replicateToBackups() {
	var state proto.AuctionState
	state.HighestPrBidder = auctionServer.highestBidPerBidder
	state.HighestBidderName = auctionServer.highestBidderName
	state.HighestBidAmount = auctionServer.highestBidAmount
	state.AuctionEndTime = auctionServer.auctionEndTime.UnixNano()
	state.ViewedRequests = auctionServer.viewedRequests

	for nodeIndex := 0; nodeIndex < len(auctionServer.nodeAddresses); nodeIndex++ {
		if nodeIndex == auctionServer.myIndex || auctionServer.deadNodes[nodeIndex] {
			continue
		}

		var replicateContext context.Context
		var cancelReplicate context.CancelFunc
		replicateContext, cancelReplicate = context.WithTimeout(context.Background(), nodeTimeout)

		var _, replicateError = auctionServer.replicaClients[nodeIndex].Replicate(replicateContext, &state)

		cancelReplicate()

		if replicateError != nil {
			// if the backup no answer withing time limit, we consider it dead and continue without it
			auctionServer.deadNodes[nodeIndex] = true
			log.Printf("Backup node %d has crashed. Continuing without it.", nodeIndex)
		}
	}
}

func (auctionServer *AuctionServer) Replicate(requestContext context.Context, state *proto.AuctionState) (*proto.ReplicateReply, error) {
	auctionServer.lock.Lock()

	// Copy into new maps, because gRPC gives a nil map when the leader's map is empty
	auctionServer.highestBidPerBidder = make(map[string]int64)
	for bidderName, bidAmount := range state.HighestPrBidder {
		auctionServer.highestBidPerBidder[bidderName] = bidAmount
	}

	auctionServer.viewedRequests = make(map[string]proto.Outcome)
	for requestKey, outcome := range state.ViewedRequests {
		auctionServer.viewedRequests[requestKey] = outcome
	}

	auctionServer.highestBidderName = state.HighestBidderName
	auctionServer.highestBidAmount = state.HighestBidAmount
	auctionServer.auctionEndTime = time.Unix(0, state.AuctionEndTime)

	auctionServer.lock.Unlock()

	log.Printf("Got state from the leader: highest bid is %d by %s", state.HighestBidAmount, state.HighestBidderName)

	var reply proto.ReplicateReply
	return &reply, nil
}

// The leader is the live node with the lowest index.
func (auctionServer *AuctionServer) currentLeader() int {
	for nodeIndex := 0; nodeIndex < len(auctionServer.nodeAddresses); nodeIndex++ {
		if auctionServer.deadNodes[nodeIndex] == false {
			return nodeIndex
		}
	}

	return auctionServer.myIndex
}

// Pings a node that did not answer. If the ping also fails, the node has crashed.
func (auctionServer *AuctionServer) markDeadIfCrashed(nodeIndex int) {
	var pingContext context.Context
	var cancelPing context.CancelFunc
	pingContext, cancelPing = context.WithTimeout(context.Background(), nodeTimeout)

	var request proto.PingRequest
	var _, pingError = auctionServer.replicaClients[nodeIndex].Ping(pingContext, &request)

	cancelPing()

	if pingError == nil {
		return
	}

	auctionServer.lock.Lock()
	auctionServer.deadNodes[nodeIndex] = true
	var newLeader int = auctionServer.currentLeader()
	auctionServer.lock.Unlock()

	log.Printf("Node %d has crashed. Node %d is now the leader.", nodeIndex, newLeader)
}

func (auctionServer *AuctionServer) Ping(requestContext context.Context, request *proto.PingRequest) (*proto.PingReply, error) {
	var reply proto.PingReply
	return &reply, nil
}

func main() {
	var nodeIndex int
	var nodeList string
	var auctionDuration time.Duration
	var endTimeText string

	flag.IntVar(&nodeIndex, "id", 0, "this node's position in the node list, starting at 0")
	flag.StringVar(&nodeList, "nodes", "localhost:5001,localhost:5002,localhost:5003", "addresses of all auction nodes, in the same order on every node")
	flag.StringVar(&endTimeText, "end", "", "when the auction ends, as a clock time today (HH:MM:SS). Give every node the same value")
	flag.DurationVar(&auctionDuration, "duration", 100*time.Second, "how long the auction lasts, only used if -end is not given")
	flag.Parse()

	// All nodes must agree on when the auction ends. With -end every node gets the same absolute
	// time. With -duration each node counts from its own start, so the nodes can disagree.
	var auctionEndTime time.Time

	if endTimeText != "" {
		var clockTime, parseError = time.ParseInLocation(time.TimeOnly, endTimeText, time.Local)

		if parseError != nil {
			log.Fatalf("Could not read -end %q, expected HH:MM:SS: %v", endTimeText, parseError)
		}

		var now time.Time = time.Now()
		auctionEndTime = time.Date(now.Year(), now.Month(), now.Day(), clockTime.Hour(), clockTime.Minute(), clockTime.Second(), 0, time.Local)
	} else {
		auctionEndTime = time.Now().Add(auctionDuration)
		log.Printf("Warning: no -end given. The end time is counted from when this node started, so it may differ from the other nodes.")
	}

	var auctionServer AuctionServer
	auctionServer.highestBidPerBidder = make(map[string]int64)
	auctionServer.highestBidderName = ""
	auctionServer.highestBidAmount = 0
	auctionServer.auctionEndTime = auctionEndTime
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
