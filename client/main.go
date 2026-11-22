package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"auction/proto"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// How long to wait for a node. Must be longer than the server's worst case for one request:
// forwardTimeout (2s, dead leader) + nodeTimeout (1s, ping) + forwarding to the new leader.
const requestTimeout time.Duration = 6 * time.Second

type Bidder struct {
	name             string
	connections      []*grpc.ClientConn
	auctionClients   []proto.AuctionClient
	currentNodeIndex int
	nextRequestId    int64
}

func (bidder *Bidder) moveToNextNode() {
	bidder.currentNodeIndex = bidder.currentNodeIndex + 1

	if bidder.currentNodeIndex == len(bidder.auctionClients) {
		bidder.currentNodeIndex = 0
	}

	fmt.Println("Switching to node", bidder.currentNodeIndex)
}

func (bidder *Bidder) sendBid(words []string) {
	if len(words) < 2 {
		fmt.Println("Usage: bid <amount>")
		return
	}

	var amountAsText string = words[1]

	var bidAmount int64
	var parseError error
	bidAmount, parseError = strconv.ParseInt(amountAsText, 10, 64)

	if parseError != nil {
		fmt.Println("That is not a valid amount.")
		return
	}

	var request proto.BidRequest
	request.Bidder = bidder.name
	request.Amount = bidAmount
	request.RequestId = bidder.nextRequestId

	bidder.nextRequestId = bidder.nextRequestId + 1

	var numberOfNodes int = len(bidder.auctionClients)

	for attempt := 0; attempt < numberOfNodes; attempt++ {
		var auctionClient proto.AuctionClient = bidder.auctionClients[bidder.currentNodeIndex]

		var requestContext context.Context
		var cancelRequest context.CancelFunc
		requestContext, cancelRequest = context.WithTimeout(context.Background(), requestTimeout)

		var reply *proto.BidReply
		var bidError error
		reply, bidError = auctionClient.Bid(requestContext, &request)

		cancelRequest()

		if bidError == nil {
			fmt.Println(reply.Outcome)
			return
		}

		fmt.Println("Node", bidder.currentNodeIndex, "did not answer:", bidError)

		bidder.moveToNextNode()
	}

	fmt.Println("No node answered, so we do not know if the bid went through.")
}

func (bidder *Bidder) askForResult() {
	var request proto.ResultRequest

	var numberOfNodes int = len(bidder.auctionClients)

	for attempt := 0; attempt < numberOfNodes; attempt++ {
		var auctionClient proto.AuctionClient = bidder.auctionClients[bidder.currentNodeIndex]

		var requestContext context.Context
		var cancelRequest context.CancelFunc
		requestContext, cancelRequest = context.WithTimeout(context.Background(), requestTimeout)

		var reply *proto.ResultReply
		var resultError error
		reply, resultError = auctionClient.Result(requestContext, &request)

		cancelRequest()

		if resultError == nil {
			if reply.Over {
				fmt.Printf("The auction is over. The winner is %s with a bid of %d.\n", reply.Bidder, reply.Amount)
			} else {
				fmt.Printf("The highest bid is %d by %s.\n", reply.Amount, reply.Bidder)
			}

			return
		}

		fmt.Println("Node", bidder.currentNodeIndex, "did not answer:", resultError)

		bidder.moveToNextNode()
	}

	fmt.Println("No node answered.")
}

func main() {
	var bidderName string
	var nodeList string

	flag.StringVar(&bidderName, "name", "anon", "your name as a bidder")
	flag.StringVar(&nodeList, "nodes", "localhost:5001,localhost:5002,localhost:5003", "addresses of all auction nodes")
	flag.Parse()

	var bidder Bidder
	bidder.name = bidderName
	bidder.currentNodeIndex = 0
	bidder.nextRequestId = time.Now().UnixNano()

	var nodeAddresses []string = strings.Split(nodeList, ",")

	for nodeIndex := 0; nodeIndex < len(nodeAddresses); nodeIndex++ {
		var connection *grpc.ClientConn
		var connectionError error
		connection, connectionError = grpc.NewClient(nodeAddresses[nodeIndex], grpc.WithTransportCredentials(insecure.NewCredentials()))

		if connectionError != nil {
			log.Fatal(connectionError)
		}

		bidder.connections = append(bidder.connections, connection)
		bidder.auctionClients = append(bidder.auctionClients, proto.NewAuctionClient(connection))
	}

	fmt.Println("Commands: bid <amount> | result | quit")

	var inputScanner *bufio.Scanner = bufio.NewScanner(os.Stdin)

	for inputScanner.Scan() {
		var line string = inputScanner.Text()
		var words []string = strings.Fields(line)

		if len(words) == 0 {
			continue
		}

		var command string = words[0]

		if command == "bid" {
			bidder.sendBid(words)
		} else if command == "result" {
			bidder.askForResult()
		} else if command == "quit" {
			break
		} else {
			fmt.Println("Unknown command.")
		}
	}

	for nodeIndex := 0; nodeIndex < len(bidder.connections); nodeIndex++ {
		bidder.connections[nodeIndex].Close()
	}
}
