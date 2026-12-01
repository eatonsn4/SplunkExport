package main

import (
 "context"
 "crypto/sha256"
 "database/sql"
 "encoding/hex"
 "fmt"
 "os"
 "time"
)

// completeVerifiedDelivery rechecks source and published final SHA-256,
// and atomically persists the digest alongside the job's done transition.
// This provides an auditable completion record, not just a Boolean status.
func completeVerifiedDelivery(ctx context.Context, db *sql.DB, job Job, source, target string, guard func()error) error {
 if guard!=nil{if err:=guard();err!=nil{return err}}
 src,err:=os.Stat(source);if err!=nil{return err}
 dst,err:=os.Stat(target);if err!=nil{return err}
 if !src.Mode().IsRegular()||!dst.Mode().IsRegular(){return fmt.Errorf("delivery source/final is not regular")}
 if src.Size()!=dst.Size(){return fmt.Errorf("delivery byte count mismatch: source=%d destination=%d",src.Size(),dst.Size())}
 expected,err:=hashFileContext(ctx,source);if err!=nil{return fmt.Errorf("final source SHA-256: %w",err)}
 actual,err:=hashFileContext(ctx,target);if err!=nil{return fmt.Errorf("final destination SHA-256: %w",err)}
 if expected!=actual{return fmt.Errorf("final SHA-256 mismatch for %s",target)}
 proof:=verifiedCopyResult{Mode:"sha256",SHA256:expected,Bytes:src.Size(),SourceInfo:src,FinalInfo:dst}
 return completeVerifiedDeliveryWithProof(ctx,db,job,source,target,guard,proof)
}

// completeSizeDelivery reconciles an already-published final in size mode.
// A size match establishes transfer completeness by the configured byte-count
// policy; it does not assert that the file contents are identical.
func completeSizeDelivery(ctx context.Context, db *sql.DB, job Job, source, target string, guard func()error) error {
 if err:=ctx.Err();err!=nil{return err}
 if guard!=nil{if err:=guard();err!=nil{return err}}
 src,err:=os.Lstat(source);if err!=nil{return err}
 dst,err:=os.Lstat(target);if err!=nil{return err}
 if !src.Mode().IsRegular()||!dst.Mode().IsRegular(){return fmt.Errorf("delivery source/final is not regular")}
 if src.Size()!=dst.Size(){return fmt.Errorf("delivery byte count mismatch: source=%d destination=%d",src.Size(),dst.Size())}
 proof:=verifiedCopyResult{Mode:"size",Bytes:src.Size(),SourceInfo:src,FinalInfo:dst}
 return completeVerifiedDeliveryWithProof(ctx,db,job,source,target,guard,proof)
}

// completeVerifiedDeliveryWithProof persists the SHA-256 already verified
// during transfer. Unlike crash recovery, this fast path does not read the
// entire source or destination a second time.
func completeVerifiedDeliveryWithProof(ctx context.Context, db *sql.DB, job Job, source, target string, guard func()error, proof verifiedCopyResult) error {
 if err:=ctx.Err();err!=nil{return err}
 if guard!=nil{if err:=guard();err!=nil{return err}}
 if proof.SourceInfo==nil||proof.FinalInfo==nil{return fmt.Errorf("missing verified delivery proof")}
 src,err:=os.Lstat(source);if err!=nil{return err}
 dst,err:=os.Lstat(target);if err!=nil{return err}
 if !src.Mode().IsRegular()||!dst.Mode().IsRegular()||
  !os.SameFile(src,proof.SourceInfo)||!os.SameFile(dst,proof.FinalInfo)||
  src.Size()!=proof.Bytes||dst.Size()!=proof.Bytes||
  !src.ModTime().Equal(proof.SourceInfo.ModTime())||
  !dst.ModTime().Equal(proof.FinalInfo.ModTime()){
  return fmt.Errorf("verified source/destination identity or metadata changed before completion")
 }
 if err=ctx.Err();err!=nil{return err}
 if guard!=nil{if err=guard();err!=nil{return err}}

 err=retrySQLiteBusy(ctx,"verified delivery completion",func()error{
  // Each attempt opens and closes its own short transaction. A failed
  // commit or SQLITE_BUSY must not trigger another physical transfer.
  tx,err:=db.BeginTx(ctx,nil);if err!=nil{return err}
  defer tx.Rollback()
  result,err:=tx.ExecContext(ctx,"UPDATE jobs SET stage='done',csv=?,final=?,csv_bytes=?,final_bytes=?,error='' WHERE id=? AND stage='transfer_running'",
   job.CSV,job.Final,job.BytesCSV,job.BytesFinal,job.ID)
  if err!=nil{return err}
  n,err:=result.RowsAffected();if err!=nil{return err}
  if n!=1{return fmt.Errorf("verified completion rejected for job %d",job.ID)}
  var digest string
  switch proof.Mode{
  case "sha256":
   digest=hex.EncodeToString(proof.SHA256[:])
   if len(digest)!=sha256.Size*2{return fmt.Errorf("unexpected SHA-256 encoding")}
  case "size":
   digest=""
  default:
   return fmt.Errorf("unsupported proof verification mode %q",proof.Mode)
  }
  if _,err=tx.ExecContext(ctx,"INSERT INTO delivery_integrity(job_id,sha256,bytes,verification_mode) VALUES(?,?,?,?)",job.ID,digest,proof.Bytes,proof.Mode);err!=nil{return err}
  if _,err=tx.ExecContext(ctx,`UPDATE transfer_timings SET completed_unix_ns=?,bytes=? WHERE job_id=? AND completed_unix_ns IS NULL`,time.Now().UnixNano(),proof.Bytes,job.ID);err!=nil{return err}
  return tx.Commit()
 })
 if err!=nil&&ctx.Err()==nil{return persistenceError("verified delivery completion",err)}
 return err
}
