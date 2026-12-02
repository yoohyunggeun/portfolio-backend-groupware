package dev.portfolio.groupware;

import com.fasterxml.jackson.databind.*;
import com.zaxxer.hikari.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.JdbcTransactionManager;
import java.nio.channels.*;
import java.nio.file.*;
import java.sql.Timestamp;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;

/** Existing owned submitted document only. No provisioning, cleanup, HTTP or admission execution. */
public final class Stage8ApprovalWithdrawRaceChecks {
    static final ObjectMapper JSON=new ObjectMapper()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final Path INPUT=Path.of("/run/config/stage8-groupware-race.json");
    static final Path CHECKPOINT=Path.of("/output/groupware-approve-withdraw-checkpoint.private.json");
    static final Path OUTPUT=Path.of("/output/groupware-approve-withdraw.safe.json");
    static final Map<String,Object> saved=new LinkedHashMap<>();
    static final List<String> checks=new ArrayList<>();
    static String phase="PRECONDITION";
    static boolean checkpointCreated;
    record Outcome(String action,int status,String code,long started,long ended){}
    static void ok(boolean value,String label){if(!value)throw new IllegalStateException(label);checks.add(label);}
    static long number(Map<String,Object> row,String name){return ((Number)row.get(name)).longValue();}
    static String unrelatedProjection(JdbcTemplate db,String doc)throws Exception {
        var all=new TreeMap<String,List<String>>();
        for(String table:List.of("organization","app_user","membership","app_session","document_identity","document","document_approver","submission","approval_step","document_event","deletion_receipt","idempotency_record","approval_verification")){
            var rows=new ArrayList<String>();for(var row:db.queryForList("SELECT * FROM "+table)){
                if(Set.of("document","submission","approval_step","document_event","idempotency_record").contains(table)&&doc.equals(row.get(table.equals("document")?"id":"document_id")))continue;
                var values=new TreeMap<String,Object>();row.forEach((k,v)->values.put(k,v instanceof Timestamp t?t.toInstant().toString():v instanceof java.time.LocalDateTime t?t.toString():v instanceof byte[] b?HexFormat.of().formatHex(b):v));rows.add(JSON.writeValueAsString(values));
            }Collections.sort(rows);all.put(table,rows);
        }return GroupwareService.sha(JSON.writeValueAsString(all));
    }
    static synchronized void save()throws Exception {
        Path temp=Files.createTempFile(CHECKPOINT.getParent(),"gw-race-",".tmp");
        try{Files.writeString(temp,JSON.writerWithDefaultPrettyPrinter().writeValueAsString(saved));
            try(FileChannel out=FileChannel.open(temp,StandardOpenOption.WRITE)){out.force(true);}
            Files.move(temp,CHECKPOINT,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        }finally{Files.deleteIfExists(temp);}
    }
    static GroupwareService.Actor actor(JdbcTemplate db,JdbcTemplate metadata,String space,String scope,String key){
        var owned=metadata.queryForList("SELECT user_id FROM demo_actor WHERE space_id=? AND actor_key=?",space,key);
        ok(owned.size()==1,"existing_owned_actor_"+key);
        var rows=db.queryForList("SELECT m.user_id,m.role,s.token_hash,s.expires_at FROM membership m JOIN app_session s ON s.organization_id=m.organization_id AND s.user_id=m.user_id WHERE m.organization_id=? AND m.user_id=? AND m.active=TRUE AND s.revoked_at IS NULL AND s.expires_at>UTC_TIMESTAMP(6)",scope,owned.getFirst().get("user_id"));
        ok(rows.size()==1,"existing_active_"+key);var r=rows.getFirst();
        return new GroupwareService.Actor(r.get("user_id").toString(),scope,r.get("role").toString(),r.get("token_hash").toString(),GroupwareService.iso(r.get("expires_at")));
    }
    static Outcome call(GroupwareService service,GroupwareService.Actor actor,String key,String doc,long version,String action,CountDownLatch ready,CountDownLatch go,CountDownLatch entered)throws Exception {
        ready.countDown();if(!go.await(5,TimeUnit.SECONDS))throw new IllegalStateException("start_barrier_timeout");
        long start=System.nanoTime();entered.countDown();if(!entered.await(5,TimeUnit.SECONDS))throw new IllegalStateException("command_entry_barrier_timeout");int status;String code=null;
        var body=JSON.createObjectNode();String path="/api/v1/documents/"+doc+"/"+action;
        try{status=service.command(actor,key,"POST",path,GroupwareService.etag(version),body,doc,false,a->service.action(a,doc,GroupwareService.etag(version),action,body)).status();}
        catch(Problem problem){status=problem.status;code=problem.code;}
        return new Outcome(action,status,code,start,System.nanoTime());
    }
    static void run()throws Exception {
        ok("production-rehearsal-v1".equals(System.getenv("DEMO_RUN_MODE")),"rehearsal_mode_only");
        ok(!Files.exists(CHECKPOINT)&&!Files.exists(OUTPUT),"fresh_output_no_automatic_rerun");
        ok(Files.isRegularFile(INPUT)&&!Files.isSymbolicLink(INPUT)&&Files.size(INPUT)<4096,"fixed_input_regular_bounded");
        JsonNode in=JSON.readTree(Files.readString(INPUT));
        Set<String> expected=Set.of("fixtureId","spaceId","organizationId","documentId","expectedVersion","expectedRevision");
        ok(in.isObject()&&in.size()==expected.size(),"exact_input_fields");in.fieldNames().forEachRemaining(k->{if(!expected.contains(k))throw new IllegalStateException("input_field");});
        for(String k:List.of("fixtureId","spaceId","organizationId","documentId")){ok(in.path(k).isTextual(),"typed_"+k);GroupwareService.uuid(in.path(k).asText());}
        ok(in.path("expectedVersion").isIntegralNumber()&&in.path("expectedVersion").asLong()==2&&in.path("expectedRevision").isIntegralNumber()&&in.path("expectedRevision").asInt()==1,"fixed_submitted_v2_revision1");
        RuntimeConfig.prepare();Guard.check();String space=in.path("spaceId").asText(),scope=in.path("organizationId").asText(),doc=in.path("documentId").asText();
        ok(in.path("fixtureId").asText().equals(RuntimeConfig.value("FIXTURE_ID")),"configured_fixture_matches_input");
        Path journal=Path.of(RuntimeConfig.value("DEMO_PRIVATE_DIR")).resolve("demo-retired.private.journal");RuntimeConfig.regular(journal,5*1024*1024);
        try(FileChannel channel=FileChannel.open(journal,StandardOpenOption.READ,StandardOpenOption.WRITE);FileLock exclusive=channel.tryLock()){
            ok(exclusive!=null,"api_off_exclusive_existing_journal");
            HikariConfig config=new HikariConfig();config.setJdbcUrl(RuntimeConfig.value("GROUPWARE_DB_URL"));config.setUsername(RuntimeConfig.value("GROUPWARE_DB_USER"));config.setPassword(RuntimeConfig.value("GROUPWARE_DB_PASSWORD"));config.setMaximumPoolSize(2);config.setMinimumIdle(0);config.setConnectionTimeout(1500);config.setValidationTimeout(1000);config.setConnectionInitSql("SET SESSION innodb_lock_wait_timeout=2");config.setPoolName("owned-approve-withdraw");RuntimeConfig.tls(config);
            HikariConfig maintenance=new HikariConfig();maintenance.setJdbcUrl(RuntimeConfig.value("GROUPWARE_DB_URL"));maintenance.setUsername(RuntimeConfig.value("DEMO_DB_USER"));maintenance.setPassword(RuntimeConfig.value("DEMO_DB_PASSWORD"));maintenance.setMaximumPoolSize(1);maintenance.setMinimumIdle(0);maintenance.setReadOnly(true);maintenance.setConnectionTimeout(1500);maintenance.setValidationTimeout(1000);maintenance.setPoolName("owned-race-metadata-readonly");RuntimeConfig.tls(maintenance);
            try(HikariDataSource pool=new HikariDataSource(config);HikariDataSource metadataPool=new HikariDataSource(maintenance)){
                JdbcTemplate db=new JdbcTemplate(pool);db.setQueryTimeout(4);
                JdbcTemplate metadata=new JdbcTemplate(metadataPool);metadata.setQueryTimeout(4);
                ok(SchemaReadiness.ready(db),"current_schema_ready");
                ok(in.path("fixtureId").asText().equals(db.queryForObject("SELECT fixture_id FROM demo_instance_guard WHERE id=1 AND mode='production-rehearsal-v1' AND state='READY'",String.class)),"actual_fixture_marker_ready");
                ok(db.queryForObject("SELECT COUNT(*) FROM demo_space WHERE id=? AND scope_id=? AND state='ACTIVE' AND hard_expires_at>UTC_TIMESTAMP(6)",Long.class,space,scope)==1,"existing_owned_active_scope");
                ok(metadata.queryForObject("SELECT COUNT(*) FROM demo_lease WHERE space_id=?",Long.class,space)==0,"no_inflight_api_lease");
                var author=actor(db,metadata,space,scope,"authorA");var approver=actor(db,metadata,space,scope,"approverA");var second=actor(db,metadata,space,scope,"approverB");
                var before=db.queryForMap("SELECT * FROM document WHERE organization_id=? AND id=?",scope,doc);
                ok(number(before,"version")==2&&number(before,"revision")==1&&number(before,"current_step")==1&&number(before,"step_count")==2&&"SUBMITTED".equals(before.get("status"))&&before.get("archived_at")==null&&author.userId().equals(before.get("author_id")),"both_commands_valid_same_initial_document");
                var steps=db.queryForList("SELECT position,user_id,status FROM approval_step WHERE organization_id=? AND document_id=? AND revision=1 ORDER BY position",scope,doc);
                ok(steps.size()==2&&approver.userId().equals(steps.get(0).get("user_id"))&&second.userId().equals(steps.get(1).get("user_id"))&&steps.stream().allMatch(r->"PENDING".equals(r.get("status"))),"first_current_approver_two_pending_no_approval");
                long events=db.queryForObject("SELECT COUNT(*) FROM document_event WHERE organization_id=? AND document_id=?",Long.class,scope,doc);
                String unrelatedBefore=unrelatedProjection(db,doc);
                String approveKey=UUID.randomUUID().toString(),withdrawKey=UUID.randomUUID().toString();
                saved.put("kind","EXISTING_OWNED_GW_APPROVE_WITHDRAW_V1");saved.put("input",in);saved.put("approveKey",approveKey);saved.put("withdrawKey",withdrawKey);saved.put("eventsBefore",events);saved.put("phase","INTENTS_SAVED");
                Files.writeString(CHECKPOINT,JSON.writeValueAsString(saved),StandardOpenOption.CREATE_NEW);checkpointCreated=true;save();
                GroupwareService service=new GroupwareService(db,new JdbcTransactionManager(pool),JSON);
                ExecutorService workers=Executors.newFixedThreadPool(2);CountDownLatch ready=new CountDownLatch(2),go=new CountDownLatch(1),entered=new CountDownLatch(2);Outcome approve,withdraw;
                try{
                    var a=workers.submit(()->call(service,approver,approveKey,doc,2,"approve",ready,go,entered));var b=workers.submit(()->call(service,author,withdrawKey,doc,2,"withdraw",ready,go,entered));
                    ok(ready.await(5,TimeUnit.SECONDS),"two_workers_ready_before_release");phase="RACE_STARTED";saved.put("phase",phase);save();go.countDown();
                    approve=a.get(15,TimeUnit.SECONDS);withdraw=b.get(15,TimeUnit.SECONDS);
                }finally{go.countDown();workers.shutdown();if(!workers.awaitTermination(20,TimeUnit.SECONDS)){workers.shutdownNow();throw new IllegalStateException("workers_unresolved");}}
                saved.put("approveStatus",approve.status());saved.put("withdrawStatus",withdraw.status());saved.put("phase","RESULTS_SAVED");save();
                phase="VERIFY_EXISTING_WINNER";ok(Math.max(approve.started(),withdraw.started())<Math.min(approve.ended(),withdraw.ended()),"native_command_intervals_overlap");
                ok((approve.status()==200&&withdraw.status()==412)||(approve.status()==412&&withdraw.status()==200),"approve_withdraw_exact_one200_one412");
                Outcome loser=approve.status()==412?approve:withdraw;ok("stale_version".equals(loser.code()),"loser_original_version_stale");
                var after=db.queryForMap("SELECT * FROM document WHERE organization_id=? AND id=?",scope,doc);boolean approveWon=approve.status()==200;
                ok(number(after,"version")==3&&number(after,"revision")==1,"one_document_version_increment");
                ok(db.queryForObject("SELECT COUNT(*) FROM document_event WHERE organization_id=? AND document_id=?",Long.class,scope,doc)==events+1,"one_new_event_only");
                ok(db.queryForObject("SELECT COUNT(*) FROM idempotency_record WHERE organization_id=? AND document_id=? AND request_key IN (?,?) AND response_status=200",Long.class,scope,doc,approveKey,withdrawKey)==1,"one_success_cache_only");
                ok(db.queryForObject("SELECT COUNT(*) FROM idempotency_record WHERE organization_id=? AND document_id=? AND request_key IN (?,?)",Long.class,scope,doc,approveKey,withdrawKey)==1,"loser_has_no_cached_side_effect");
                ok(db.queryForObject("SELECT COUNT(*) FROM approval_verification WHERE organization_id=? AND document_id=?",Long.class,scope,doc)==0,"not_final_no_verification_registered");
                var afterSteps=db.queryForList("SELECT position,user_id,status FROM approval_step WHERE organization_id=? AND document_id=? AND revision=1 ORDER BY position",scope,doc);
                ok(afterSteps.size()==2&&approver.userId().equals(afterSteps.get(0).get("user_id"))&&second.userId().equals(afterSteps.get(1).get("user_id"))&&"PENDING".equals(afterSteps.get(1).get("status"))&&(approveWon?"APPROVED":"PENDING").equals(afterSteps.get(0).get("status")),"exact_original_approval_line_states");
                var submission=db.queryForMap("SELECT status,closed_at FROM submission WHERE organization_id=? AND document_id=? AND revision=1",scope,doc);
                ok((approveWon?"SUBMITTED":"WITHDRAWN").equals(submission.get("status"))&&(approveWon?submission.get("closed_at")==null:submission.get("closed_at")!=null),"exact_original_submission_state");
                ok(db.queryForObject("SELECT COUNT(*) FROM document_event WHERE organization_id=? AND document_id=? AND version=3 AND kind=? AND actor_id=?",Long.class,scope,doc,approveWon?"APPROVED":"WITHDRAWN",approveWon?approver.userId():author.userId())==1,"winner_event_kind_actor_exact");
                if(approveWon){ok("SUBMITTED".equals(after.get("status"))&&number(after,"current_step")==2,"approve_winner_next_approver");ok(db.queryForObject("SELECT COUNT(*) FROM approval_step WHERE organization_id=? AND document_id=? AND revision=1 AND status='APPROVED'",Long.class,scope,doc)==1,"one_first_approval");}
                else{ok("WITHDRAWN".equals(after.get("status"))&&after.get("current_step")==null,"withdraw_winner_terminal_round");ok(db.queryForObject("SELECT COUNT(*) FROM approval_step WHERE organization_id=? AND document_id=? AND revision=1 AND status='APPROVED'",Long.class,scope,doc)==0,"withdraw_winner_no_approval");}
                ok(unrelatedBefore.equals(unrelatedProjection(db,doc)),"unrelated_rows_in_thirteen_tables_exact");
                var result=new LinkedHashMap<String,Object>();result.put("result","PASS_EXISTING_OWNED_NATIVE_PAIR");result.put("checks",checks);result.put("winner",approveWon?"approve":"withdraw");result.put("approveStatus",approve.status());result.put("withdrawStatus",withdraw.status());result.put("postVersion",3);result.put("postRevision",1);result.put("postStatus",after.get("status"));result.put("newSpacesDocumentsActors",0);result.put("scope","original current domain command/action plus JdbcTransactionManager, API stopped; HTTP/BFF/demo admission/attempt ledger bypassed; not public quota proof or both-schedule observation");
                saved.put("phase","VERIFIED");save();Files.writeString(OUTPUT,JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result),StandardOpenOption.CREATE_NEW);
            }
        }
    }
    public static void main(String[] args){try{if(args.length!=0)throw new IllegalStateException("no_args");run();System.out.println("PASS existing owned approval-withdraw native pair");}catch(Exception failure){try{if(checkpointCreated){saved.put("failedPhase",phase);saved.put("phase","STOPPED_RECONCILE_SAME_KEYS");save();}Files.writeString(Path.of("/output/groupware-approve-withdraw-failure.safe.json"),JSON.writeValueAsString(Map.of("result","STOP","phase",phase,"checks",checks,"errorType",failure.getClass().getSimpleName(),"newObjects",0)),StandardOpenOption.CREATE_NEW);}catch(Exception ignored){}System.err.println("GROUPWARE_EXISTING_RACE_STOP");System.exit(1);}}
}
