package main

import (
 "context"
 "fmt"
 "os"
 "path/filepath"
 "testing"
)

func TestDiscoverThousandsOfIndexDirectories(t *testing.T) {
 root:=t.TempDir()
 const count=1200
 for i:=0;i<count;i++{
  idx:=fmt.Sprintf("index_%04d",i)
  bucket:=filepath.Join(root,idx,"colddb","db_100_10_1")
  if err:=os.MkdirAll(bucket,0750);err!=nil{t.Fatal(err)}
  if err:=os.WriteFile(filepath.Join(bucket,"bucket_data"),[]byte("abc"),0600);err!=nil{t.Fatal(err)}
 }
 c:=defaults()
 c.IndexRoot=root
 jobs,err:=discover(context.Background(),c)
 if err!=nil{t.Fatal(err)}
 if len(jobs)!=count{t.Fatalf("discovered %d buckets in %d indexes",len(jobs),count)}
 for _,j:=range jobs{if j.Size!=3{t.Fatalf("unexpected size %d for %s",j.Size,j.Index)}}
}

func TestDiscoverUsesPersistedSizesOnlyForUnchangedPaths(t *testing.T) {
 root:=t.TempDir()
 warm:=filepath.Join(root,"index","db","db_100_10_1")
 cold:=filepath.Join(root,"index","colddb","db_100_10_1")
 if err:=os.MkdirAll(warm,0750);err!=nil{t.Fatal(err)}
 file:=filepath.Join(warm,"bucket_data")
 if err:=os.WriteFile(file,[]byte("1234"),0600);err!=nil{t.Fatal(err)}
 db,err:=openState(filepath.Join(t.TempDir(),"state.sqlite"));if err!=nil{t.Fatal(err)}
 defer db.Close()
 c:=defaults();c.IndexRoot=root;c.IncludeWarm=true
 initial,err:=discoverWithState(context.Background(),c,db);if err!=nil{t.Fatal(err)}
 if len(initial)!=1||initial[0].Size!=4{t.Fatalf("initial jobs: %+v",initial)}
 if _,err=ingestDiscovery(db,initial);err!=nil{t.Fatal(err)}
 // Existing unmodified identity should not require recursively recalculating
 // its size on each discovery interval.
 if err=os.WriteFile(file,[]byte("modified metadata"),0600);err!=nil{t.Fatal(err)}
 cached,err:=discoverWithState(context.Background(),c,db);if err!=nil{t.Fatal(err)}
 if len(cached)!=1||cached[0].Size!=4{t.Fatalf("cache not used: %+v",cached)}
 if err=os.MkdirAll(cold,0750);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(filepath.Join(cold,"data"),[]byte("new cold path"),0600);err!=nil{t.Fatal(err)}
 relocated,err:=discoverWithState(context.Background(),c,db);if err!=nil{t.Fatal(err)}
 coldSeen:=false
 for _,j:=range relocated{
  if j.Source==cold{
   coldSeen=true
   if j.Size!=int64(len("new cold path")){t.Fatalf("moved bucket size not recalculated: %d",j.Size)}
  }
 }
 if !coldSeen{t.Fatal("moved cold bucket not found")}
}

func TestDiscoverRespectsIndexAllowlistAcrossManyFolders(t *testing.T){
 root:=t.TempDir()
 for _,idx:=range []string{"first","second","third"}{
  if err:=os.MkdirAll(filepath.Join(root,idx,"colddb","db_1_0_1"),0750);err!=nil{t.Fatal(err)}
 }
 c:=defaults();c.IndexRoot=root;c.Indexes="second"
 found,err:=discover(context.Background(),c);if err!=nil{t.Fatal(err)}
 if len(found)!=1||found[0].Index!="second"{t.Fatalf("unexpected indexes: %+v",found)}
}
