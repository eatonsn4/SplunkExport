package main
import("context";"fmt";"os";"os/exec";"path/filepath";"runtime";"strings")
// discover enumerates closed Splunk bucket directories for configured indexes.
// Cold directories are the default; IncludeWarm adds warm directories, never
// active hot buckets. This is filesystem discovery, not a Splunk search.
func discover(ctx context.Context,c Config)([]Job,error){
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
  if len(allow)>0&&!allow[idx]{continue}
  parts:=[]string{"colddb"}
  if c.IncludeWarm{parts=append(parts,"db")}
  for _,part:=range parts{
   dir:=filepath.Join(p,part);entries,e:=os.ReadDir(dir);if e!=nil{continue}
   for _,entry:=range entries{
    if !entry.IsDir()||(!strings.HasPrefix(entry.Name(),"db_")&&!strings.HasPrefix(entry.Name(),"rb_")){continue}
    source:=filepath.Join(dir,entry.Name());canonical,e:=filepath.EvalSymlinks(source);if e!=nil||seen[canonical]{continue};seen[canonical]=true
    var size int64
    _=filepath.WalkDir(source,func(p string,d os.DirEntry,e error)error{if e==nil&&d.Type().IsRegular(){if st,e:=d.Info();e==nil{size+=st.Size()}};return nil})
    out=append(out,Job{Index:idx,Bucket:entry.Name(),Source:source,Size:size})
   }
  }
 }
 return out,nil
}
