package main

import (
 "bufio"
 "bytes"
 "strings"
 "testing"
)

func TestSCPAck(t *testing.T) {
 tests:=[]struct{in string;ok bool}{
  {"\x00",true},
  {"\x01permission denied\n",false},
  {"\x02out of space\n",false},
  {"\x03",false},
  {"",false},
 }
 for _,tc:=range tests {
  err:=scpAck(bufio.NewReader(bytes.NewBufferString(tc.in)))
  if (err==nil)!=tc.ok {t.Errorf("ack %q: err=%v",tc.in,err)}
 }
}
func TestQuoteRemote(t *testing.T) {
 got:=quoteRemote("/data/o'brien events")
 if got!="'/data/o'\\''brien events'" {t.Fatalf("unexpected shell escaping: %q",got)}
 if strings.Contains(got,"\n"){t.Fatal("newline unexpectedly introduced")}
}
