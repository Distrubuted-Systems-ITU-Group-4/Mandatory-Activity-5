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

func sendBid(auctionClient proto.AuctionClient, bidderName string, words []string) {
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

	var requestContext context.Context
	var cancelRequest context.CancelFunc
	requestContext, cancelRequest = context.WithTimeout(context.Background(), 2*time.Second)

	var request proto.BidRequest
	request.Bidder = bidderName
	request.Amount = bidAmount

	var reply *proto.BidReply
	var bidError error
	reply, bidError = auctionClient.Bid(requestContext, &request)

	cancelRequest()

	if bidError != nil {
		fmt.Println("Error:", bidError)
		return
	}

	fmt.Println(reply.Outcome)
}

func askForResult(auctionClient proto.AuctionClient) {
	var requestContext context.Context
	var cancelRequest context.CancelFunc
	requestContext, cancelRequest = context.WithTimeout(context.Background(), 2*time.Second)

	var request proto.ResultRequest

	var reply *proto.ResultReply
	var resultError error
	reply, resultError = auctionClient.Result(requestContext, &request)

	cancelRequest()

	if resultError != nil {
		fmt.Println("Error:", resultError)
		return
	}

	if reply.Over {
		fmt.Printf("The auction is over. The winner is %s with a bid of %d.\n", reply.Bidder, reply.Amount)
	} else {
		fmt.Printf("The highest bid is %d by %s.\n", reply.Amount, reply.Bidder)
	}
}

func main() {
	var bidderName string
	var serverAddress string

	flag.StringVar(&bidderName, "name", "anon", "your name as a bidder")
	flag.StringVar(&serverAddress, "addr", "localhost:5000", "the address of the auction node")
	flag.Parse()

	var connection *grpc.ClientConn
	var connectionError error
	connection, connectionError = grpc.NewClient(serverAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))

	if connectionError != nil {
		log.Fatal(connectionError)
	}

	var auctionClient proto.AuctionClient = proto.NewAuctionClient(connection)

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
			sendBid(auctionClient, bidderName, words)
		} else if command == "result" {
			askForResult(auctionClient)
		} else if command == "quit" {
			break
		} else {
			fmt.Println("Unknown command.")
		}
	}

	connection.Close()
}
