package main

import (
 "context"
 "database/sql"
 "os"
 "path/filepath"
 "strings"
 "testing"
)

func TestSizeModeDefaultsAndConfiguration(t *testing.T){
 c,err:=loadConfig(nil);if err!=nil{t.Fatal(err)}
 if c.VerificationMode!="size"{t.Fatalf("default verification=%q",c.VerificationMode)}
 c,err=loadConfig([]string{"--verification-mode","sha256"});if err!=nil{t.Fatal(err)}
 if c.VerificationMode!="sha256"{t.Fatalf("CLI verification=%q",c.VerificationMode)}
 file:=filepath.Join(t.TempDir(),"settings.ini")
 if err:=os.WriteFile(file,[]byte("[main]\nverification_mode = sha256\n"),0600);err!=nil{t.Fatal(err)}
 c,err=loadConfig([]string{"--config",file});if err!=nil{t.Fatal(err)}
 if c.VerificationMode!="sha256"{t.Fatalf("INI verification=%q",c.VerificationMode)}
 if _,err=loadConfig([]string{"--verification-mode","random"});err==nil{t.Fatal("unknown verification mode accepted")}
}

func TestSizeCopyTransfersCompleteFileAndRenames(t *testing.T){
 src,target,data:=createTransferFixture(t)
 proof,err:=copySizeWithResult(context.Background(),src,target,nil);if err!=nil{t.Fatal(err)}
 if proof.Mode!="size"||proof.Bytes!=int64(len(data)){t.Fatalf("unexpected size proof: %+v",proof)}
 if proof.SHA256!=([32]byte{}){t.Fatal("size-only proof must not claim a SHA-256")}
 assertTransferred(t,src,target) // test-only full verification
 if !os.SameFile(proof.FinalInfo,proof.FinalInfo){t.Fatal("missing final file identity")}
}

func TestSizeCopyRestartsStalePartialRatherThanTrustingPrefix(t *testing.T){
 src,target,data:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 prefix:=append([]byte(nil),data[:len(data)/2]...)
 prefix[5]^=0xff
 if err:=os.WriteFile(target+".part",prefix,0600);err!=nil{t.Fatal(err)}
 if _,err:=copySizeWithResult(context.Background(),src,target,nil);err!=nil{t.Fatal(err)}
 assertTransferred(t,src,target)
}

func TestSizeCopyRejectsExistingFinal(t *testing.T){
 src,target,_:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(target,[]byte("existing"),0600);err!=nil{t.Fatal(err)}
 if _,err:=copySizeWithResult(context.Background(),src,target,nil);!strings.Contains(err.Error(),"destination already exists"){t.Fatalf("expected collision: %v",err)}
}

func TestSizeProofStoredWithoutFakeChecksum(t *testing.T){
 src,target,_:=createTransferFixture(t)
 root:=t.TempDir()
 db,err:=openState(filepath.Join(root,"state.sqlite"));if err!=nil{t.Fatal(err)}
 defer db.Close()
 j:=Job{Index:"main",Bucket:"db_10_1_1",Source:"original",Size:100,CSV:src}
 if err=addJob(db,j);err!=nil{t.Fatal(err)}
 jobs,err:=allJobs(db);if err!=nil{t.Fatal(err)}
 j=jobs[0];j.CSV=src
 if err=transition(db,j.ID,"export_pending","transfer_running",j);err!=nil{t.Fatal(err)}
 proof,err:=copySizeWithResult(context.Background(),src,target,nil);if err!=nil{t.Fatal(err)}
 if err=completeVerifiedDeliveryWithProof(context.Background(),db,j,src,target,nil,proof);err!=nil{t.Fatal(err)}
 var digest,mode string;var size int64
 if err=db.QueryRow("SELECT sha256,verification_mode,bytes FROM delivery_integrity WHERE job_id=?",j.ID).Scan(&digest,&mode,&size);err!=nil{t.Fatal(err)}
 if digest!=""||mode!="size"||size!=proof.Bytes{t.Fatalf("wrong size audit: digest=%q mode=%q bytes=%d",digest,mode,size)}
 var stage string
 if err=db.QueryRow("SELECT stage FROM jobs WHERE id=?",j.ID).Scan(&stage);err!=nil{t.Fatal(err)}
 if stage!="done"{t.Fatalf("wrong stage %q",stage)}
}

func TestDeliveryIntegrityMigrationPreservesPriorSHA256(t *testing.T){
 path:=filepath.Join(t.TempDir(),"state.sqlite")
 db,err:=sql.Open("sqlite",path);if err!=nil{t.Fatal(err)}
 if _,err=db.Exec("CREATE TABLE delivery_integrity(job_id INTEGER PRIMARY KEY, sha256 TEXT NOT NULL, bytes INTEGER NOT NULL, verified_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)");err!=nil{t.Fatal(err)}
 if _,err=db.Exec("INSERT INTO delivery_integrity(job_id,sha256,bytes) VALUES(1,'abc',42)");err!=nil{t.Fatal(err)}
 if err=db.Close();err!=nil{t.Fatal(err)}
 db,err=openState(path);if err!=nil{t.Fatal(err)}
 defer db.Close()
 var digest,mode string
 if err=db.QueryRow("SELECT sha256,verification_mode FROM delivery_integrity WHERE job_id=1").Scan(&digest,&mode);err!=nil{t.Fatal(err)}
 if digest!="abc"||mode!="sha256"{t.Fatalf("historic audit lost: %q %q",digest,mode)}
}

func TestSizeCopyIgnoresLegacyDestinationLock(t *testing.T){
 src,target,data:=createTransferFixture(t)
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{t.Fatal(err)}
 lock:=target+".splunkexport-lock"
 if err:=os.Mkdir(lock,0700);err!=nil{t.Fatal(err)}
 if err:=os.WriteFile(target+".part",data[:len(data)/2],0600);err!=nil{t.Fatal(err)}
 proof,err:=copySizeWithResult(context.Background(),src,target,nil);if err!=nil{t.Fatal(err)}
 if proof.Mode!="size"{t.Fatalf("unexpected mode %q",proof.Mode)}
 assertTransferred(t,src,target)
 if _,err:=os.Stat(lock);err!=nil{t.Fatalf("legacy lock directory unexpectedly modified: %v",err)}
}
