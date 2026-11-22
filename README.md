# Distributed Auction

Start three nodes in separate terminals. Use the same `--end` time (HH:MM:SS) for all of them:

```
go run ./server --id 0 --end 14:30:00
go run ./server --id 1 --end 14:30:00
go run ./server --id 2 --end 14:30:00
```

Start a client:

```
go run ./client --name alice
```

Commands: `bid <amount>`, `result`, `quit`.
