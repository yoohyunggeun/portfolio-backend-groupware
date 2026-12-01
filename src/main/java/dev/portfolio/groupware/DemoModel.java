package dev.portfolio.groupware;
import java.time.*;import java.sql.Timestamp;import java.util.*;
/** Fixed organization adapter. Entire visitor cleanup differs from business purge. */
final class DemoModel{
 static boolean task(){return false;}
 static String dbUrl(){return Guard.env("GROUPWARE_DB_URL");}
 static Map<String,String> roles(){return Map.of("managerA","MANAGER","authorA","MEMBER","approverA","MEMBER","approverB","MEMBER","outsiderA","MEMBER");}
 static String display(String key){return key.equals("managerA")?"조직 관리자":key.equals("authorA")?"기안 담당":key.equals("approverA")?"검토 담당":key.equals("approverB")?"승인 담당":"일반 구성원";}
 static void seed(DemoService d,String space,String scope,Instant end){
  d.db.update("INSERT INTO organization(id,name) VALUES(?,?)",scope,"나의 전자결재 체험");
  for(var r:new TreeMap<>(roles()).entrySet()){String id=UUID.randomUUID().toString();d.db.update("INSERT INTO app_user(id,display_name) VALUES(?,?)",id,display(r.getKey()));d.db.update("INSERT INTO membership(organization_id,user_id,role) VALUES(?,?,?)",scope,id,r.getValue());d.db.update("INSERT INTO demo_actor(space_id,actor_key,user_id,role,display_name) VALUES(?,?,?,?,?)",space,r.getKey(),id,r.getValue(),display(r.getKey()));d.db.update("INSERT INTO app_session(token_hash,organization_id,user_id,expires_at,revoked_at) VALUES(?,?,?,?,NULL)",DemoService.sha(d.token(space,r.getKey())),scope,id,Timestamp.from(end));}
  String author=d.db.queryForObject("SELECT user_id FROM demo_actor WHERE space_id=? AND actor_key='authorA'",String.class,space),doc=UUID.randomUUID().toString();d.db.update("INSERT INTO document_identity(id,organization_id,author_id,created_at) VALUES(?,?,?,UTC_TIMESTAMP(6))",doc,scope,author);d.db.update("INSERT INTO document(id,organization_id,author_id,title,document_type,content,step_count,created_at,updated_at) VALUES(?,?,?,?,'GENERAL',?,2,UTC_TIMESTAMP(6),UTC_TIMESTAMP(6))",doc,scope,author,"월간 운영계획 검토","운영 현황을 확인하고 다음 달 일정과 협업 사항을 검토합니다.");int pos=1;for(String key:List.of("approverA","approverB")){String user=d.db.queryForObject("SELECT user_id FROM demo_actor WHERE space_id=? AND actor_key=?",String.class,space,key);d.db.update("INSERT INTO document_approver VALUES(?,?,?,?)",scope,doc,pos++,user);}d.db.update("INSERT INTO document_event(id,organization_id,document_id,actor_id,kind,version,revision,from_status,to_status,occurred_at) VALUES(?,?,?,?,'CREATED',1,0,NULL,'DRAFT',UTC_TIMESTAMP(6))",UUID.randomUUID().toString(),scope,doc,author);
 }
 static void clean(DemoService d,String space,String scope){
  if(d.db.queryForObject("SELECT COUNT(*) FROM demo_space WHERE id=? AND scope_id=? AND state='DRAINING'",Long.class,space,scope)!=1)throw new IllegalStateException("demo_cleanup_scope");
  var actors=d.db.queryForList("SELECT user_id FROM demo_actor WHERE space_id=?",space);
  for(var a:actors)if(d.db.queryForObject("SELECT COUNT(*) FROM membership WHERE user_id=? AND organization_id<>?",Long.class,a.get("user_id"),scope)!=0)throw new IllegalStateException("demo_cross_scope_actor");
  for(String table:List.of("idempotency_record","deletion_receipt","approval_verification","document_event","approval_step","submission","document_approver","document","document_identity"))d.db.update("DELETE FROM "+table+" WHERE organization_id=?",scope);
  d.db.update("DELETE FROM demo_request WHERE space_id=?",space);d.db.update("DELETE FROM demo_lease WHERE space_id=?",space);
  d.db.update("DELETE FROM app_session WHERE organization_id=?",scope);d.db.update("DELETE FROM membership WHERE organization_id=?",scope);d.db.update("DELETE FROM organization WHERE id=?",scope);d.db.update("DELETE FROM demo_actor WHERE space_id=?",space);
  for(var a:actors)d.db.update("DELETE FROM app_user WHERE id=?",a.get("user_id"));
 }
}

