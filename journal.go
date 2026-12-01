package main

import (
 "errors"
 "fmt"
 "os"
 "path/filepath"
)

// bucketJournal identifies Splunk's raw-event journal without opening or
// decompressing it. Splunk may use zstd (.zst), gzip (.gz), or lz4 (.lz4)
// depending on indexes.conf journalCompression and bucket age.
// An absent journal is an error for sample selection, not proof that the
// bucket contains no events.
func bucketJournal(bucket string) (string,error) {
 rawdata:=filepath.Join(bucket,"rawdata")
 for _,name:=range []string{"journal.zst","journal.gz","journal.lz4"} {
  journal:=filepath.Join(rawdata,name)
  info,err:=os.Stat(journal)
  if errors.Is(err,os.ErrNotExist){continue}
  if err!=nil{return "",fmt.Errorf("inspect %s: %w",journal,err)}
  if !info.Mode().IsRegular(){return "",fmt.Errorf("journal not a regular file: %s",journal)}
  if info.Size()==0{return "",fmt.Errorf("journal is empty: %s",journal)}
  return journal,nil
 }
 return "",fmt.Errorf("no supported rawdata journal in %s (checked journal.zst, journal.gz, journal.lz4)",rawdata)
}
