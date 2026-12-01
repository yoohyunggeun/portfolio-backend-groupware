package dev.portfolio.groupware;
import org.springframework.stereotype.Service;import org.springframework.transaction.*;import org.springframework.transaction.support.TransactionTemplate;import org.springframework.dao.*;import java.util.*;import java.time.*;
@Service final class DocumentReport{
 final GroupwareService s;final ReportPdf pdf;final TransactionTemplate read;
 DocumentReport(GroupwareService s,PlatformTransactionManager manager,ReportPdf pdf){this.s=s;this.pdf=pdf;read=new TransactionTemplate(manager);read.setReadOnly(true);read.setIsolationLevel(TransactionDefinition.ISOLATION_REPEATABLE_READ);read.setTimeout(5);}
 Map<String,Object> get(GroupwareService.Actor request,String id,Map<String,String> q){
 GroupwareService.uuid(id);if(!Set.of("revision","expectedDocumentVersion").containsAll(q.keySet()))throw Problem.bad();Integer selected=null;Long expected=null;
 try{if(q.containsKey("revision")){if(!q.get("revision").matches("[1-9][0-9]{0,8}"))throw Problem.bad();selected=Integer.valueOf(q.get("revision"));}if(q.containsKey("expectedDocumentVersion")){if(!q.get("expectedDocumentVersion").matches("[1-9][0-9]{0,17}"))throw Problem.bad();expected=Long.valueOf(q.get("expectedDocumentVersion"));}}catch(NumberFormatException e){throw Problem.bad();}
 final Integer rev=selected;final Long version=expected;
 try{return read.execute(tx->{
 // This first MVCC read defines both current authorization and document/snapshot state for the report.
 var actors=s.db.queryForList("SELECT m.role,s.expires_at FROM app_session s JOIN membership m ON m.organization_id=s.organization_id AND m.user_id=s.user_id WHERE s.token_hash=? AND s.user_id=? AND s.organization_id=? AND s.revoked_at IS NULL AND s.expires_at>UTC_TIMESTAMP(6) AND m.active=TRUE",request.hash(),request.userId(),request.organizationId());
 if(actors.size()!=1)throw new Problem(401,"unauthorized");var ar=actors.getFirst();var a=new GroupwareService.Actor(request.userId(),request.organizationId(),ar.get("role").toString(),request.hash(),GroupwareService.iso(ar.get("expires_at")));
 var r=s.row(a,id,false);long v=GroupwareService.n(r,"version");if(version!=null&&version!=v)throw new Problem(409,"report_version_changed");
 boolean draft=rev==null&&r.get("status").equals("DRAFT");Map<String,Object> snapshot=null;int documentRevision=(int)GroupwareService.n(r,"revision");
 if(!draft)snapshot=s.submission(a,id,rev==null?documentRevision:rev);
 Map<String,Object> m=new LinkedHashMap<>();m.put("documentId",id);m.put("documentVersion",v);m.put("documentRevision",documentRevision);m.put("source",rev==null?"CURRENT":"REVISION");m.put("isDraft",draft);m.put("revision",draft?null:snapshot.get("revision"));m.put("status",draft?"DRAFT":snapshot.get("status"));m.put("currentDocumentStatus",r.get("status"));m.put("archivedAt",GroupwareService.iso(r.get("archived_at")));m.put("title",draft?r.get("title"):snapshot.get("title"));m.put("documentType",draft?r.get("document_type"):snapshot.get("documentType"));m.put("author",Map.of("id",r.get("author_id"),"displayName",r.get("author_name")));m.put("createdAt",GroupwareService.iso(r.get("created_at")));m.put("submittedAt",draft?null:snapshot.get("submittedAt"));m.put("closedAt",draft?null:snapshot.get("closedAt"));m.put("generatedAt",Instant.now().toString());m.put("content",draft?r.get("content"):snapshot.get("content"));
 if(draft){List<Map<String,Object>> steps=new ArrayList<>();for(var line:s.line(a,id)){Map<String,Object> row=new LinkedHashMap<>();row.put("userId",line.get("user_id"));row.put("displayName",line.get("display_name"));row.put("position",line.get("position"));row.put("status","PENDING");row.put("comment",null);row.put("decidedAt",null);steps.add(Collections.unmodifiableMap(row));}m.put("steps",List.copyOf(steps));}else m.put("steps",List.copyOf((List<?>)snapshot.get("steps")));
 m.put("verification",ApprovalVerification.get(s.db,s.json,a.organizationId(),id,draft?null:((Number)snapshot.get("revision")).intValue()));m.put("notice","합성 계정으로 작동하는 시연 문서이며 실제 본인확인·전자서명 인증은 제공하지 않습니다. 이름은 조회 시점 표시명이며, 본문과 결재 결정은 선택 회차 기준입니다.");m.put("pdfTextWarnings",pdf.warnings(m));return Collections.unmodifiableMap(m);
 });}catch(CannotCreateTransactionException e){throw new Problem(503,"database_unavailable");}catch(TransactionException|DataAccessException e){throw new Problem(503,"report_unavailable");}
 }
}



