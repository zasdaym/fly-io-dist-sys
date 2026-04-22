go build -o app .
maelstrom test -w broadcast --bin ./app --node-count 25 --time-limit 20 --rate 100 --latency 100
