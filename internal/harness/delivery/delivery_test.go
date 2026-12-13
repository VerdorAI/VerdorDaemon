package delivery

import (
	"github.com/VerdorAI/VerdorDaemon/internal/contracts"
	"testing"
)

func TestDecideAndBatch(t *testing.T) {
	p := Profile{HostQueue: true}
	if Decide(p, Steer, "T", "T") == nil || Decide(p, FollowUp, "T", "T") != nil {
		t.Fatal("queue must not imply steer")
	}
	p.InPlace = true
	for _, intent := range []Intent{Steer, FollowUp} {
		if Decide(p, intent, "T", "old") == nil || Decide(p, intent, "", "T") == nil || Decide(p, intent, "T", "T") != nil {
			t.Fatal(intent)
		}
	}
	r := contracts.DeliveryRecord{ClientID: "a", TargetTurnID: "T", Intent: "follow_up"}
	other := r
	other.ClientID = "b"
	items := []contracts.DeliveryRecord{r, r, other, r}
	if len(Next(items, true)) != 2 || len(Next(items, false)) != 1 {
		t.Fatal("invalid batch")
	}
	items[1].TargetTurnID = "T2"
	if len(Next(items, true)) != 1 {
		t.Fatal("crossed turn boundary")
	}
}
