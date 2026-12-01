package main
import("context";"database/sql";"fmt";"os";"os/exec";"path/filepath";"runtime";"strings")
// discover enumerates closed Splunk bucket directories for configured indexes.
// Cold directories are the default; IncludeWarm adds warm directories, never
// active hot buckets. This is filesystem discovery, not a Splunk search.
func discover(ctx context.Context,c Config)([]Job,error){
 return discoverWithState(ctx,c,nil)
}

// discoverWithState reuses a known bucket size when its source path is unchanged.
// It avoids recursively statting the same closed bucket on every discovery
// interval, while still measuring new or relocated buckets. Database lookups
// are indexed and do not require loading the entire SQLite inventory into RAM.
func discoverWithState(ctx context.Context,c Config,db *sql.DB)([]Job,error){
 paths:=map[string]string{}
 root:=c.IndexRoot
 if root==""{
  out,e:=exec.CommandContext(ctx,c.Splunk,"btool","indexes","list","--debug").CombinedOutput()
  if e==nil{
   index:=""
   for _,line:=range strings.Split(string(out),"\n"){
    l:=strings.TrimSpace(line)
    if strings.Contains(l,"[")&&strings.Contains(l,"]"){a:=strings.LastIndex(l,"]");b:=strings.LastIndex(l[:a],"[");if b>=0{index=l[b+1:a]}}
    if strings.Contains(l,"homePath")&&strings.Contains(l,"=")&&index!=""{
     v:=os.ExpandEnv(strings.TrimSpace(strings.SplitN(l,"=",2)[1]));if filepath.IsAbs(v){paths[index]=filepath.Dir(v)}
    }
   }
  }
  if len(paths)==0{
   root=os.Getenv("SPLUNK_DB")
   if root==""{if runtime.GOOS=="windows"{root="C:\\Program Files\\Splunk\\var\\lib\\splunk"}else{root="/opt/splunk/var/lib/splunk"}}
  }
 }
 if root!=""{
  entries,e:=os.ReadDir(root);if e!=nil{return nil,fmt.Errorf("index discovery: %w",e)}
  for _,entry:=range entries{if entry.IsDir(){paths[entry.Name()]=filepath.Join(root,entry.Name())}}
 }
 allow:=map[string]bool{};for _,v:=range strings.Split(c.Indexes,","){if x:=strings.TrimSpace(v);x!=""{allow[x]=true}}
 out:=[]Job{};seen:=map[string]bool{}
 for idx,p:=range paths{
  if err:=ctx.Err();err!=nil{return nil,err}
  if len(allow)>0&&!allow[idx]{continue}
  parts:=[]string{"colddb"}
  if c.IncludeWarm{parts=append(parts,"db")}
  for _,part:=range parts{
   dir:=filepath.Join(p,part);entries,e:=os.ReadDir(dir);if e!=nil{
   if os.IsNotExist(e){continue}
   return nil,fmt.Errorf("read index bucket directory %s: %w",dir,e)
  }
   for _,entry:=range entries{
    if err:=ctx.Err();err!=nil{return nil,err}
    if !entry.IsDir(){continue}
    // Replicated copies duplicate event content from originating copies.
    // Keep rb_* out of the export inventory unless explicitly enabled.
    if !strings.HasPrefix(entry.Name(),"db_")&&!(c.IncludeReplicas&&strings.HasPrefix(entry.Name(),"rb_")){continue}
    source:=filepath.Join(dir,entry.Name());canonical,e:=filepath.EvalSymlinks(source);if e!=nil{
     if os.IsNotExist(e){continue} // Bucket rolled during discovery.
     return nil,fmt.Errorf("resolve bucket %s: %w",source,e)
    }
    if seen[canonical]{continue};seen[canonical]=true
    var size int64
    cached:=false
    if db!=nil{
     var oldSource string
     e:=db.QueryRowContext(ctx,"SELECT source,source_size FROM jobs WHERE idx=? AND bucket=?",idx,entry.Name()).Scan(&oldSource,&size)
     if e!=nil&&e!=sql.ErrNoRows{return nil,fmt.Errorf("read indexed bucket %s/%s: %w",idx,entry.Name(),e)}
     cached=e==nil&&oldSource==source&&size>=0
    }
    if !cached{
     size=0
     e:=filepath.WalkDir(source,func(p string,d os.DirEntry,walkErr error)error{
      if walkErr!=nil{return walkErr}
      if err:=ctx.Err();err!=nil{return err}
      if d.Type().IsRegular(){
       st,err:=d.Info();if err!=nil{return err}
       if st.Size()>0&&size>int64(^uint64(0)>>1)-st.Size(){return fmt.Errorf("bucket size overflow: %s",source)}
       size+=st.Size()
      }
      return nil
     })
     if e!=nil{return nil,fmt.Errorf("size bucket %s: %w",source,e)}
    }
    out=append(out,Job{Index:idx,Bucket:entry.Name(),Source:source,Size:size})
   }
  }
 }
 return out,nil
}
