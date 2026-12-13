// Command reconcile inspects reservations and sets retention for reviewed records.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/charm/kube-hetero-ai/gateway/internal/meter"
	"github.com/redis/go-redis/v9"
)

func main() {
	tenant := flag.String("tenant", "", "tenant ID")
	request := flag.String("release-unforwarded", "", "request ID confirmed absent from upstream")
	at := flag.Int64("reserved-at-ms", 0, "reservation timestamp from the pending index")
	dead := flag.String("resolve-dead", "", "reviewed dead letter stream ID")
	archive := flag.String("resolve-archive", "", "reviewed archived request ID")
	epoch := flag.Int64("epoch", -1, "archived account version")
	retain := flag.Duration("retain", 0, "time to keep a reviewed record, e.g. 720h")
	flag.Parse()
	noReview := *dead == "" && *archive == "" && *epoch == -1 && *retain == 0
	list := *tenant != "" && noReview && *request == "" && *at == 0
	release := *tenant != "" && noReview && *request != "" && *at > 0
	reviewDead := *dead != "" && *archive == "" && *tenant == "" && *epoch == -1
	reviewArchive := *archive != "" && *tenant != "" && *epoch >= 0 && *dead == ""
	resolve := *request == "" && *at == 0 && *retain >= time.Second && (reviewDead || reviewArchive)
	if flag.NArg() != 0 || (!list && !release && !resolve) {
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
	m := meter.NewRedisMeter(db)
	if resolve {
		if *dead != "" {
			err = m.ResolveDead(ctx, *dead, *retain)
		} else {
			err = m.ResolveArchive(ctx, *tenant, *archive, *epoch, *retain)
		}
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("resolved dead=%q tenant=%q epoch=%d request=%q retain=%s\n", *dead, *tenant, *epoch, *archive, *retain)
		return
	}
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
	result, err := m.ReleaseUnforwarded(ctx, *tenant, *request, *at)
	if err != nil {
		log.Fatal(err)
	}
	if !result.Settled {
		log.Fatal(result.Reason)
	}
	fmt.Printf("released tenant=%q request=%q reserved_at_ms=%d\n", *tenant, *request, *at)
}
