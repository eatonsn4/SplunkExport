package main

import (
 "context"
 "crypto/sha256"
 "errors"
 "fmt"
 "io"
 "log"
 "os"
 "path/filepath"
)

// errDestinationExists indicates a separately published final path. Only this
// error may be reconciled against the source in the SQLite transfer handler.
var errDestinationExists = errors.New("destination already exists")

// copyVerified delivers a staged artifact via a filesystem mount (local or NFS).
// The stable .part file is retained after interruption for validated resumption.
// No final path is published until the complete temporary file passes SHA-256.
// A hard link publishes without replacing another writer's final file.
func copyVerified(ctx context.Context, source, target string, guard func() error) error {
 if err:=ctx.Err();err!=nil{return err}
 if guard!=nil{if err:=guard();err!=nil{return err}}
 if err:=os.MkdirAll(filepath.Dir(target),0750);err!=nil{return err}
 if _,err:=os.Lstat(target);err==nil{return fmt.Errorf("%w: %s",errDestinationExists,target)
 }else if !errors.Is(err,os.ErrNotExist){return err}

 src,err:=os.Open(source);if err!=nil{return err};defer src.Close()
 srcInfo,err:=src.Stat();if err!=nil{return err}
 if !srcInfo.Mode().IsRegular(){return fmt.Errorf("transfer source is not a regular file: %s",source)}

 tmp:=target+".part"
 if info,err:=os.Lstat(tmp);err==nil {
  if !info.Mode().IsRegular(){return fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 }else if !errors.Is(err,os.ErrNotExist){return err}
 dst,err:=os.OpenFile(tmp,os.O_RDWR|os.O_CREATE,0600)
 if err!=nil{return err}
 defer dst.Close()
 partInfo,err:=dst.Stat();if err!=nil{return err}
 if !partInfo.Mode().IsRegular(){return fmt.Errorf("partial transfer is not a regular file: %s",tmp)}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return err}

 // Validate every byte of an existing partial prefix against the source.
 // A corrupt, oversized, or stale partial is restarted from byte zero;
 // never append data to an unverified partial.
 prefix:=partInfo.Size()
 h:=sha256.New()
 if prefix>srcInfo.Size(){
  log.Printf("discarding oversized partial transfer %s (%d > %d)",tmp,prefix,srcInfo.Size())
  prefix=0
 }
 if prefix>0{
  partHash:=sha256.New()
  srcHash:=sha256.New()
  if _,err=io.CopyN(io.MultiWriter(srcHash,h),&contextReader{ctx:ctx,r:src},prefix);err!=nil{return fmt.Errorf("read source prefix: %w",err)}
  if _,err=dst.Seek(0,io.SeekStart);err!=nil{return err}
  if _,err=io.CopyN(partHash,&contextReader{ctx:ctx,r:dst},prefix);err!=nil{return fmt.Errorf("read partial prefix: %w",err)}
  if !equalDigest(srcHash.Sum(nil),partHash.Sum(nil)){
   log.Printf("discarding corrupt or stale partial transfer %s",tmp)
   prefix=0
   h.Reset()
  }
 }
 if prefix==0{
  if err=dst.Truncate(0);err!=nil{return err}
  if _,err=src.Seek(0,io.SeekStart);err!=nil{return err}
 }
 if _,err=dst.Seek(prefix,io.SeekStart);err!=nil{return err}
 if _,err=src.Seek(prefix,io.SeekStart);err!=nil{return err}
 written,err:=io.Copy(io.MultiWriter(dst,h),&contextReader{ctx:ctx,r:src})
 if err!=nil{return fmt.Errorf("transfer interrupted at byte %d: %w",prefix+written,err)}
 if err=ctx.Err();err!=nil{return err}
 if prefix+written!=srcInfo.Size(){return fmt.Errorf("source size changed during transfer (%d != %d)",prefix+written,srcInfo.Size())}
 if err=dst.Sync();err!=nil{return fmt.Errorf("sync partial transfer: %w",err)}

 // Read back both the persisted destination and current source. Comparing
 // both prevents a changing staged source from being marked delivered.
 expected:=h.Sum(nil)
 tempHash,err:=hashFileContext(ctx,tmp);if err!=nil{return fmt.Errorf("hash partial destination: %w",err)}
 currentHash,err:=hashFileContext(ctx,source);if err!=nil{return fmt.Errorf("hash source after transfer: %w",err)}
 if !equalDigest(expected,tempHash[:])||!equalDigest(expected,currentHash[:]){
  return fmt.Errorf("SHA-256 verification failed, refusing publication: %s",tmp)
 }
 if guard!=nil{if err=guard();err!=nil{return err}}
 if err=ctx.Err();err!=nil{return err}
 if err=verifyOpenPartial(tmp,partInfo);err!=nil{return err}
 if err=os.Link(tmp,target);err!=nil{
  // Another worker may have published the final path between the initial
  // existence check and our link. Only an actual EEXIST is reconcilable.
  if errors.Is(err,os.ErrExist){return fmt.Errorf("%w: %s",errDestinationExists,target)}
  return fmt.Errorf("atomic no-overwrite publication failed for %s (filesystem must support hard links): %w",target,err)
 }
 finalInfo,err:=os.Lstat(target);if err!=nil{return err}
 if !finalInfo.Mode().IsRegular()||!os.SameFile(partInfo,finalInfo){return fmt.Errorf("published file identity changed: %s",target)}
 // The final path is now a second name for the verified inode. Read it again
 // after publication, before reporting success to SQLite.
 if guard!=nil{if err=guard();err!=nil{return err}}
 finalHash,err:=hashFileContext(ctx,target);if err!=nil{return fmt.Errorf("verify published destination: %w",err)}
 if !equalDigest(expected,finalHash[:]){return fmt.Errorf("published destination checksum mismatch: %s",target)}
 if err=dst.Close();err!=nil{return err}
 if err=os.Remove(tmp);err!=nil{return fmt.Errorf("remove verified partial: %w",err)}
 return nil
}

func hashFileContext(ctx context.Context,path string)([32]byte,error){
 var result [32]byte
 f,err:=os.Open(path);if err!=nil{return result,err};defer f.Close()
 h:=sha256.New()
 if _,err=io.Copy(h,&contextReader{ctx:ctx,r:f});err!=nil{return result,err}
 copy(result[:],h.Sum(nil))
 return result,nil
}

// verifyOpenPartial prevents a renamed or symlinked partial path from being
// confused with the inode held open for the verified transfer.
func verifyOpenPartial(path string, opened os.FileInfo) error {
 atPath,err:=os.Lstat(path);if err!=nil{return err}
 if !atPath.Mode().IsRegular()||!os.SameFile(opened,atPath){return fmt.Errorf("partial transfer path changed during copy: %s",path)}
 return nil
}
