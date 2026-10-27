package main
import "testing"
func TestAdmission(t *testing.T){
 got:=requiredSpace(14_000_000_000,3,2.25,0)
 if got!=94_500_000_000 {t.Fatalf("got %d",got)}
 if x:=requiredSpace(1,1,1,10<<30);x!=10<<30 {t.Fatalf("floor %d",x)}
 if x:=requiredSpace(12,3,1,0);x!=36 {t.Fatalf("gzip %d",x)}
}
