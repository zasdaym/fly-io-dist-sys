go build -o app
maelstrom test -w unique-ids --bin ./app --time-limit 30 --rate 1000 --node-count 3 --availability total --nemesis partition
