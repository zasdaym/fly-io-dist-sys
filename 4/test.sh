go build -o app .
maelstrom test -w g-counter --bin ./app --node-count 3 --rate 100 --time-limit 20 --nemesis partition
