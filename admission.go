package main

// Disk admission operates on the original bucket size, not CSV/gzip size.
// The active maximum includes only jobs currently running in this stage.
func largestWithCandidate(active []int64, candidate int64) int64 {
 largest:=candidate
 for _,v:=range active {if v>largest {largest=v}}
 return largest
}

func selectFittingCandidate(pending []Job,active []int64,available uint64,workers int,multiplier float64,floor uint64)(Job,bool){
 for _,j:=range pending {
  required:=requiredSpace(largestWithCandidate(active,j.Size),workers,multiplier,floor)
  if available>=required{return j,true}
 }
 return Job{},false
}
