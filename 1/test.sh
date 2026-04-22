go build -o app .
maelstrom test -w echo --bin ./app --node-count 1 --time-limit 10
