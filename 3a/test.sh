go build -o app .
maelstrom test -w broadcast --bin ./app --node-count 1 --time-limit 20 --rate 10
