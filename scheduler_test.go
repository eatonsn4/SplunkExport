package main
import "testing"
func TestActivePlusCandidate(t *testing.T){
 active:=int64(12_000_000_000)
 candidate:=int64(14_000_000_000)
 largest:=active;if candidate>largest{largest=candidate}
 got:=requiredSpace(largest,3,2.25,0)
 if got!=94_500_000_000{t.Fatalf("wanted 94500000000 got %d",got)}
 candidate=6_000_000_000
 largest=active;if candidate>largest{largest=candidate}
 got=requiredSpace(largest,3,2.25,0)
 if got!=81_000_000_000{t.Fatalf("wanted 81000000000 got %d",got)}
}
