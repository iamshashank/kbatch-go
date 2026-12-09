package store

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	"github.com/iamshashank/kbatch-go/protocol"
	"github.com/iamshashank/kbatch-go/scripts"
)

// FormatReadyItem builds the header-prefixed ready queue entry:
// "<id>\t<rt>\t<q>\t<lane>\t<tnt>\t<bid>\t<bseq>\t<att>\t<max_att>\t<ufp>\n<raw_or_gzipped_bytes>"
//
// Separating compact metadata with '\n' lets Redis Lua inspect routing/batch fields in O(1)
// without ever running cjson.decode or decompressing gzipped job payloads on Redis's single CPU core.
func FormatReadyItem(env *protocol.Envelope, encodedPayload []byte) string {
	clean := func(s string) string {
		return strings.NewReplacer("\t", " ", "\n", " ", "\r", " ").Replace(s)
	}
	hdr := fmt.Sprintf("%s\t%s\t%s\t%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n",
		clean(env.ID),
		clean(env.Runtime),
		clean(env.Queue),
		clean(env.Fairness),
		clean(env.TenantID),
		clean(env.BatchID),
		env.BatchSeq,
		env.Attempt,
		env.MaxAttempts,
		clean(env.UniqFP),
		clean(env.JobType),
	)
	b := make([]byte, 0, len(hdr)+len(encodedPayload))
	b = append(b, hdr...)
	b = append(b, encodedPayload...)
	return string(b)
}

// FormatOffsetStr converts int64 to decimal string without fmt reflection overhead.
func FormatOffsetStr(v int64) string {
	return strconv.FormatInt(v, 10)
}

var (
	feederPlainScript         = redis.NewScript(scripts.Source("feeder_plain"))
	feederFairScript          = redis.NewScript(scripts.Source("feeder_fair"))
	checkoutBatchScript       = redis.NewScript(scripts.Source("checkout_batch"))
	renewLeasesScript         = redis.NewScript(scripts.Source("renew_leases"))
	ackBatchScript            = redis.NewScript(scripts.Source("ack_batch"))
	createBatchScript         = redis.NewScript(scripts.Source("create_batch"))
	addJobsScript             = redis.NewScript(scripts.Source("add_jobs"))
	sealBatchScript           = redis.NewScript(scripts.Source("seal_batch"))
	cancelBatchScript         = redis.NewScript(scripts.Source("cancel_batch"))
	deleteBatchScript         = redis.NewScript(scripts.Source("delete_batch"))
	mutateConfigScript        = redis.NewScript(scripts.Source("mutate_config"))
	spillOutboxScript         = redis.NewScript(scripts.Source("spill_outbox"))
	claimExpiredLeasesScript  = redis.NewScript(scripts.Source("claim_expired_leases"))
	indexDelayedScript        = redis.NewScript(scripts.Source("index_delayed"))
	claimDueScheduledScript   = redis.NewScript(scripts.Source("claim_due_scheduled"))
	cronFireScript            = redis.NewScript(scripts.Source("cron_fire"))
	drainOutboxScript         = redis.NewScript(scripts.Source("drain_outbox"))
	recoverOutboxScript       = redis.NewScript(scripts.Source("recover_outbox"))
	resetQuiescentVTimeScript = redis.NewScript(scripts.Source("reset_quiescent_vtime"))
	recordDLTViewScript       = redis.NewScript(scripts.Source("record_dlt_view"))
)
