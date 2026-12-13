// Command reconcile lists pending reservations and releases a confirmed unforwarded request.
package main

import (
	"context"
	"flag"
	"fmt"
	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/redis/go-redis/v9"
	"log"
	"os"
	"time"
)

func main() {
	tenant := flag.String("tenant", "", "tenant ID")
	request := flag.String("release-unforwarded", "", "request ID confirmed absent from upstream")
	at := flag.Int64("reserved-at-ms", 0, "reservation timestamp from the pending index")
	flag.Parse()
	if *tenant == "" || flag.NArg() != 0 || (*request == "") != (*at == 0) || *at < 0 {
		flag.Usage()
		os.Exit(2)
	}
	opts, err := redis.ParseURL(os.Getenv("REDIS_URL"))
	if err != nil {
		log.Fatal("set REDIS_URL to a valid Redis URL")
	}
	db := redis.NewClient(opts)
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if *request == "" {
		rows, err := db.ZRangeWithScores(ctx, "quota:"+*tenant+":pending", 0, 49).Result()
		if err != nil {
			log.Fatal(err)
		}
		for _, r := range rows {
			fmt.Printf("%s %.0f\n", r.Member, r.Score)
		}
		return
	}
	result, err := meter.NewRedisMeter(db).ReleaseUnforwarded(ctx, *tenant, *request, *at)
	if err != nil {
		log.Fatal(err)
	}
	if !result.Settled {
		log.Fatal(result.Reason)
	}
	fmt.Printf("released tenant=%q request=%q reserved_at_ms=%d\n", *tenant, *request, *at)
}
