package main

import (
 "errors"
 "math"
 "github.com/shirou/gopsutil/v4/disk"
)

func diskFree(path string)(uint64,error){
 usage,e:=disk.Usage(path);if e!=nil{return 0,e}
 return usage.Free,nil
}
func requiredSpace(largest int64,workers int,multiplier float64,floor uint64)uint64{
 if largest<0||workers<1||multiplier<=0{return math.MaxUint64}
 need:=math.Ceil(float64(largest)*float64(workers)*multiplier)
 if math.IsInf(need,0)||need>=float64(math.MaxUint64){return math.MaxUint64}
 n:=uint64(need);if n<floor{return floor};return n
}
func canStart(path string,largest int64,workers int,multiplier float64,floor uint64)(bool,uint64,uint64,error){
 free,e:=diskFree(path);if e!=nil{return false,0,0,e}
 need:=requiredSpace(largest,workers,multiplier,floor)
 return free>=need,free,need,nil
}
var _=errors.New
