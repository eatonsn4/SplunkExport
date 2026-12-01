package main

import (
 "context"
 "fmt"
 "os"
 "path/filepath"
 "testing"
)

func TestDeliveryIntegrityRefusesCorruptedPublishedFile(t *testing.T){
 root:=t.TempDir()
 db,err:=openState(filepath.Join(root,"state.db"));if err!=nil{t.Fatal(err)};defer db.Close()
 source:=filepath.Join(root,"source.csv")
 target:=filepath.Join(root,"destination.csv")
 if err=os.WriteFile(source,[]byte("valid\n"),0600);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(target,[]byte("wrong\n"),0600);err!=nil{t.Fatal(err)}
 j:=Job{Index:"main",Bucket:"b",Source:"bucket",Size:10,CSV:source}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)};j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 if err=completeVerifiedDelivery(context.Background(),db,j,source,target,nil);err==nil{t.Fatal("accepted mismatched source and destination SHA-256")}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="transfer_running"{t.Fatalf("marked corrupt file done: %s",jobs[0].Stage)}
 var count int
 if err=db.QueryRow("SELECT COUNT(*) FROM delivery_integrity WHERE job_id=?",j.ID).Scan(&count);err!=nil{t.Fatal(err)}
 if count!=0{t.Fatal("recorded delivery digest despite failed hash comparison")}
}

func TestVerifiedDeliveryProofCommitsExistingDigest(t *testing.T){
 root:=t.TempDir()
 db,err:=openState(filepath.Join(root,"state.sqlite"));if err!=nil{t.Fatal(err)}
 defer db.Close()
 source:=filepath.Join(root,"source.csv")
 target:=filepath.Join(root,"mount","final.csv")
 data:=[]byte("_time,_raw\n1,hello\n")
 if err=os.WriteFile(source,data,0600);err!=nil{t.Fatal(err)}
 proof,err:=copyVerifiedWithResult(context.Background(),source,target,nil);if err!=nil{t.Fatal(err)}
 j:=Job{Index:"main",Bucket:"db_1_0_1",Source:"bucket",CSV:source,Size:int64(len(data))}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 if err=completeVerifiedDeliveryWithProof(context.Background(),db,j,source,target,nil,proof);err!=nil{t.Fatal(err)}
 jobs,err=allJobs(db);if err!=nil{t.Fatal(err)}
 if jobs[0].Stage!="done"{t.Fatalf("stage=%s",jobs[0].Stage)}
 var digest string;var size int64
 if err=db.QueryRow("SELECT sha256,bytes FROM delivery_integrity WHERE job_id=?",j.ID).Scan(&digest,&size);err!=nil{t.Fatal(err)}
 if digest!=fmt.Sprintf("%x",proof.SHA256)||size!=proof.Bytes{t.Fatalf("stored proof differs: %s/%d",digest,size)}
}
func TestVerifiedDeliveryProofRejectsChangedSource(t *testing.T){
 root:=t.TempDir()
 db,err:=openState(filepath.Join(root,"state.sqlite"));if err!=nil{t.Fatal(err)}
 defer db.Close()
 source:=filepath.Join(root,"source.csv")
 target:=filepath.Join(root,"mount","final.csv")
 if err=os.WriteFile(source,[]byte("initial"),0600);err!=nil{t.Fatal(err)}
 proof,err:=copyVerifiedWithResult(context.Background(),source,target,nil);if err!=nil{t.Fatal(err)}
 j:=Job{Index:"main",Bucket:"db_1_0_1",Source:"bucket",CSV:source,Size:7}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=source
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 if err=os.WriteFile(source,[]byte("different length"),0600);err!=nil{t.Fatal(err)}
 if err=completeVerifiedDeliveryWithProof(context.Background(),db,j,source,target,nil,proof);err==nil{t.Fatal("modified source was accepted")}
}
