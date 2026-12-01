package dev.portfolio.groupware;

import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.AbstractDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import javax.sql.DataSource;
import java.sql.*;
import java.nio.file.*;
import java.nio.channels.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Function;

/** Selected verification acceptance cases, on one new disposable tenant. No schema/trigger change. */
public final class Stage6VerificationAcceptanceChecks {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .enable(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION);
    static final List<String> TABLES = List.of("organization","app_user","membership","app_session",
        "document_identity","document","document_approver","submission","approval_step","document_event",
        "deletion_receipt","idempotency_record","approval_verification");
    static final Path OWNED = Path.of("evidence/stage6-verification-owned.safe.json");
    static final List<String> checks = new ArrayList<>();
    static JdbcTemplate root, main;
    static DataSource adminSource;
    static DemoService demo;
    static GroupwareService service;
    static DocumentReport reports;
    static GroupwareService.Actor author, first, second, manager, outsider;
    static ObjectNode checkpoint;
    static String fixture, space, scope;
    static boolean cleaned, checkpointAccepted;
    static long purgeBlockedMillis;
    record Doc(String id, GroupwareService.Reply reply) {}
    record Outcome(int status, GroupwareService.Reply reply) {}
    interface Checked { void run() throws Exception; }
    static void ok(boolean value, String label) { if (!value) throw new AssertionError(label); checks.add(label); }
    static String id() { return UUID.randomUUID().toString(); }
    static ObjectNode object(String... fields) { var out=JSON.createObjectNode();for(int i=0;i<fields.length;i+=2)out.put(fields[i],fields[i+1]);return out; }
    static void regular(Path path) { for(Path at=path.toAbsolutePath();at!=null;at=at.getParent())if(Files.isSymbolicLink(at))throw new IllegalStateException("symlink_rejected"); }
    static void save() throws Exception {
        regular(OWNED);Path temp=Files.createTempFile(OWNED.getParent(),"verification-owned-",".tmp");
        try { Files.write(temp,JSON.writeValueAsBytes(checkpoint));try(var channel=FileChannel.open(temp,StandardOpenOption.WRITE)){channel.force(true);}
            Files.move(temp,OWNED,StandardCopyOption.ATOMIC_MOVE,StandardCopyOption.REPLACE_EXISTING);
        } finally { Files.deleteIfExists(temp); }
    }
    static void phase(String name,String status) throws Exception {
        if(!name.matches("[A-Z_]{1,80}")||!status.matches("[A-Z_]{1,40}"))throw new IllegalStateException("fixed_progress_label_required");
        if(checkpointAccepted){checkpoint.put("phase",name);save();}
        var progress=new LinkedHashMap<String,Object>();progress.put("status",status);progress.put("phase",name);
        progress.put("fixtureId",fixture);progress.put("checks",checks.size());progress.put("cases",List.copyOf(checks));
        progress.put("recordedAt",Instant.now().toString());progress.put("scope","selected native verification cases; no HTTP/PDF or whole campaign claim");
        String encoded=JSON.writerWithDefaultPrettyPrinter().writeValueAsString(progress);
        Files.writeString(Path.of("evidence/stage6-verification-progress.safe.json"),encoded);
        Path immutable=Path.of("evidence/stage6-verification-phase-"+name+"-"+status+".safe.json");regular(immutable);
        if(!Files.exists(immutable))Files.writeString(immutable,encoded,StandardOpenOption.CREATE_NEW);
    }
    static Object scalar(Object v) {
        if(v instanceof byte[] b)return HexFormat.of().formatHex(b);
        if(v instanceof Timestamp t)return t.toInstant().toString();
        if(v instanceof java.time.LocalDateTime t)return t.toString();
        if(v instanceof java.math.BigDecimal n)return n.toPlainString();return v;
    }
    static String projection() throws Exception {
        var all=new LinkedHashMap<String,List<String>>();
        for(String table:TABLES){var rows=new ArrayList<String>();for(var raw:root.queryForList("SELECT * FROM "+table)){
            var normalized=new TreeMap<String,Object>();raw.forEach((k,v)->normalized.put(k,scalar(v)));rows.add(JSON.writeValueAsString(normalized));
        }Collections.sort(rows);all.put(table,rows);}
        return GroupwareService.sha(JSON.writeValueAsString(all));
    }
    static long count(String table,String doc) { return root.queryForObject("SELECT COUNT(*) FROM "+table+" WHERE organization_id=? AND document_id=?",Long.class,scope,doc); }
    static void rejected(int expected,String label,Checked work) throws Exception {
        try {work.run();throw new AssertionError("expected_rejection_missing");}
        catch(Problem p){ok(p.status==expected,label);}
    }
    static GroupwareService.Actor actor(JsonNode request,String key) {
        var body=request.deepCopy();((ObjectNode)body).put("actorKey",key);var value=demo.resolve(body);
        if(!space.equals(value.get("spaceId"))||!scope.equals(value.get("scopeId")))throw new IllegalStateException("same_owned_actor_scope_required");
        var actor=service.authenticate("Bearer "+value.get("sessionToken"));if(!scope.equals(actor.organizationId()))throw new IllegalStateException("same_owned_actor_org_required");return actor;
    }
    static Doc create(String title) throws Exception {
        var body=object("title",title,"documentType","GENERAL","content","새 자기 승인 회차의 본문과 결재 기록만 검증합니다.");
        body.set("approverIds",JSON.createArrayNode().add(first.userId()).add(second.userId()));String key=id();
        var reply=service.command(author,key,"POST","/api/v1/documents",null,body,null,false,a->service.create(a,body));
        String doc=reply.body().get("id").toString();((ArrayNode)checkpoint.get("documentIds")).add(doc);save();return new Doc(doc,reply);
    }
    static Doc action(GroupwareService.Actor who,Doc doc,String action,String key) {
        JsonNode body=Set.of("approve","reject").contains(action)?object("comment","새 자기 회차의 검토 의견입니다."):JSON.createObjectNode();
        String path="/api/v1/documents/"+doc.id()+"/"+action;
        var reply=service.command(who,key,"POST",path,doc.reply().etag(),body,doc.id(),false,
            a->Set.of("archive","restore").contains(action)?service.lifecycle(a,doc.id(),doc.reply().etag(),action,body):service.action(a,doc.id(),doc.reply().etag(),action,body));
        return new Doc(doc.id(),reply);
    }
    static GroupwareService.Reply purge(Doc doc,String key) {
        return service.command(manager,key,"DELETE","/api/v1/documents/"+doc.id(),doc.reply().etag(),JSON.createObjectNode(),doc.id(),true,
            a->service.purge(a,doc.id(),doc.reply().etag()));
    }
    @SuppressWarnings("unchecked") static Map<String,Object> verification(Doc doc) {
        return (Map<String,Object>)reports.get(author,doc.id(),Map.of("revision","1")).get("verification");
    }
    static void verified(Doc doc,String digest,String label) {
        var v=verification(doc);ok("VERIFIED".equals(v.get("status"))&&digest.equals(v.get("digest"))&&doc.id().equals(v.get("documentId"))
            &&((Number)v.get("revision")).intValue()==1,label);
    }
    static void mismatch(Doc doc,String reason,String label) { var v=verification(doc);ok("MISMATCH".equals(v.get("status"))&&reason.equals(v.get("reason")),label); }
    static List<Outcome> race(Callable<Doc> left,Callable<Doc> right) throws Exception {
        try(var workers=Executors.newFixedThreadPool(2)){var go=new CountDownLatch(1);var result=new ArrayList<Future<Outcome>>();
            for(var task:List.of(left,right))result.add(workers.submit(()->{go.await();try{return new Outcome(200,task.call().reply());}catch(Problem p){return new Outcome(p.status,null);}}));
            go.countDown();return List.of(result.get(0).get(12,TimeUnit.SECONDS),result.get(1).get(12,TimeUnit.SECONDS));
        }
    }
    static void restoreRegistry(String doc,Map<String,Object> row) {
        root.update("INSERT INTO approval_verification(organization_id,document_id,revision,verification_id,schema_version,algorithm,digest,approved_document_version,registered_at) VALUES(?,?,?,?,?,?,?,?,?)",
            scope,doc,1,row.get("verification_id"),row.get("schema_version"),row.get("algorithm"),row.get("digest"),row.get("approved_document_version"),row.get("registered_at"));
    }
    static void cleanup() throws Exception {
        if(!checkpointAccepted||checkpoint==null||!checkpoint.has("visitorHash"))return;
        String hash=checkpoint.path("visitorHash").asText();if(!hash.matches("[a-f0-9]{64}"))throw new IllegalStateException("owned_hash_required");
        var rows=demo.db.queryForList("SELECT id,scope_id,state FROM demo_space WHERE visitor_hash=?",hash);
        if(rows.isEmpty()){checkpoint.put("state","NO_ROW_OBSERVED");save();cleaned=true;return;}
        ok(rows.size()==1,"cleanup_unique_owned_generation");var row=rows.getFirst();String found=row.get("id").toString(),org=row.get("scope_id").toString();
        ok((space==null||space.equals(found))&&(scope==null||scope.equals(org)),"cleanup_exact_owned_space_scope");
        space=found;scope=org;GroupwareService.uuid(space);GroupwareService.uuid(scope);checkpoint.put("spaceId",space).put("scopeId",scope);save();
        demo.tx.execute(tx->{demo.control();var current=demo.db.queryForMap("SELECT * FROM demo_space WHERE id=? AND scope_id=? FOR UPDATE",space,scope);
            if(!"DELETED".equals(current.get("state")))demo.drain(current);return null;});demo.tick();
        ok("DELETED".equals(root.queryForObject("SELECT state FROM demo_space WHERE id=?",String.class,space)),"owned_tenant_deleted");
        checkpoint.put("state","DELETED");save();cleaned=true;
    }
    static void run() throws Exception {
        ok(!Files.exists(OWNED),"fresh_output_no_replacement");
        ok(root.queryForObject("SELECT COUNT(*) FROM demo_space WHERE state<>'DELETED'",Long.class)==0,"target_api_stopped_no_active_tenant");
        ok(main.queryForObject("SELECT @@SESSION.innodb_lock_wait_timeout",Integer.class)==2,"test_connections_match_production_lockwait_two_seconds");
        String baseline=projection();String visitor=Base64.getUrlEncoder().withoutPadding().encodeToString(java.security.SecureRandom.getSeed(32));
        checkpoint=object("kind","GROUPWARE_VERIFICATION_ACCEPTANCE_OWNED_V1","fixtureId",fixture,"visitorHash",DemoService.sha(visitor),"state","PROVISIONING");
        checkpoint.putArray("documentIds");checkpointAccepted=true;save();var request=object("visitorKey",visitor,"issuedAt",Instant.ofEpochMilli(System.currentTimeMillis()).toString(),"actorKey","authorA");
        var value=demo.resolve(request);space=value.get("spaceId").toString();scope=value.get("scopeId").toString();checkpoint.put("spaceId",space).put("scopeId",scope).put("state","ACTIVE");save();
        author=service.authenticate("Bearer "+value.get("sessionToken"));first=actor(request,"approverA");second=actor(request,"approverB");manager=actor(request,"managerA");outsider=actor(request,"outsiderA");
        ok(scope.equals(author.organizationId())&&"MANAGER".equals(manager.role()),"exact_owned_author_and_manager");
        phase("OWNED_TENANT_PROVISIONED","IN_PROGRESS");

        Doc one=create("새 자기 승인 기록 검증");var draft=reports.get(author,one.id(),Map.of());
        ok("NOT_APPROVED".equals(((Map<?,?>)draft.get("verification")).get("status")),"draft_not_approved");
        one=action(author,one,"submit",id());ok("NOT_APPROVED".equals(verification(one).get("status")),"submitted_not_registered");
        one=action(first,one,"approve",id());ok(count("approval_verification",one.id())==0,"partial_approval_has_no_registration");
        final Doc pending=one;String approveKey=id();String beforeInjection=projection(),injected=id();
        root.update("INSERT INTO approval_verification VALUES(?,?,?,?,1,'SHA-256',?,1,UTC_TIMESTAMP(6))",scope,one.id(),1,injected,"0".repeat(64));
        try {String before=projection();rejected(503,"existing_unique_constraint_registration_failure503",()->action(second,pending,"approve",approveKey));
            ok(before.equals(projection()),"failed_final_approval_decision_event_reply_and_registration_rollback");
        } finally {root.update("DELETE FROM approval_verification WHERE organization_id=? AND document_id=? AND revision=1 AND verification_id=?",scope,one.id(),injected);}
        ok(beforeInjection.equals(projection()),"own_registration_fault_injection_restored_exact");
        phase("REGISTRATION_FAILURE_ROLLBACK","IN_PROGRESS");
        var same=race(()->action(second,pending,"approve",approveKey),()->action(second,pending,"approve",approveKey));
        ok(same.stream().allMatch(x->x.status()==200)&&same.stream().filter(x->x.reply().replay()).count()==1,"same_original_key_final_approval_one_effect_one_replay");
        one=new Doc(one.id(),same.getFirst().reply());var registration=verification(one);String digest=registration.get("digest").toString();
        ok(digest.matches("[a-f0-9]{64}")&&"VERIFIED".equals(registration.get("status"))&&count("approval_verification",one.id())==1,"final_approval_registered_lower_hex_and_verified");
        phase("SAME_KEY_FINAL_APPROVAL","IN_PROGRESS");

        String content=root.queryForObject("SELECT content FROM submission WHERE organization_id=? AND document_id=? AND revision=1",String.class,scope,one.id());
        try {root.update("UPDATE submission SET content=? WHERE organization_id=? AND document_id=? AND revision=1",content+" 변조",scope,one.id());mismatch(one,"CONTENT_CHANGED","approved_body_tamper_detected");
            ok(digest.equals(verification(one).get("digest")),"mismatch_returns_registered_digest_not_new_calculation");}
        finally {root.update("UPDATE submission SET content=? WHERE organization_id=? AND document_id=? AND revision=1",content,scope,one.id());}
        verified(one,digest,"body_restore_matches_original_digest");
        String comment=root.queryForObject("SELECT comment FROM approval_step WHERE organization_id=? AND document_id=? AND revision=1 AND position=2",String.class,scope,one.id());
        try {root.update("UPDATE approval_step SET comment=? WHERE organization_id=? AND document_id=? AND revision=1 AND position=2","합성 변경 의견",scope,one.id());mismatch(one,"CONTENT_CHANGED","decision_comment_tamper_detected");}
        finally {root.update("UPDATE approval_step SET comment=? WHERE organization_id=? AND document_id=? AND revision=1 AND position=2",comment,scope,one.id());}
        verified(one,digest,"decision_restore_matches_original_digest");
        try {root.update("UPDATE submission SET status='REJECTED' WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());mismatch(one,"INVALID_APPROVAL_STATE","registered_invalid_state_is_mismatch_not_notapproved");}
        finally {root.update("UPDATE submission SET status='APPROVED' WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());}
        Object closed=root.queryForObject("SELECT closed_at FROM submission WHERE organization_id=? AND document_id=? AND revision=1",Timestamp.class,scope,one.id());
        try {root.update("UPDATE submission SET closed_at=NULL WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());mismatch(one,"INVALID_APPROVAL_STATE","registered_missing_final_time_fails_closed");}
        finally {root.update("UPDATE submission SET closed_at=? WHERE organization_id=? AND document_id=? AND revision=1",closed,scope,one.id());}
        String changed=(digest.charAt(0)=='0'?"1":"0")+digest.substring(1);
        try {root.update("UPDATE approval_verification SET digest=? WHERE organization_id=? AND document_id=? AND revision=1",changed,scope,one.id());mismatch(one,"CONTENT_CHANGED","stored_digest_tamper_detected");
            ok(changed.equals(verification(one).get("digest")),"stored_digest_not_silently_repaired");}
        finally {root.update("UPDATE approval_verification SET digest=? WHERE organization_id=? AND document_id=? AND revision=1",digest,scope,one.id());}
        try {root.update("UPDATE approval_verification SET schema_version=2 WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());mismatch(one,"UNSUPPORTED_METADATA","unknown_schema_never_verified");}
        finally {root.update("UPDATE approval_verification SET schema_version=1 WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());}
        try {root.update("UPDATE approval_verification SET algorithm='SHA-512' WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());mismatch(one,"UNSUPPORTED_METADATA","unknown_algorithm_never_verified");}
        finally {root.update("UPDATE approval_verification SET algorithm='SHA-256' WHERE organization_id=? AND document_id=? AND revision=1",scope,one.id());}
        verified(one,digest,"all_injected_metadata_restored_verified");
        phase("TAMPER_CASES_RESTORED","IN_PROGRESS");
        String display=root.queryForObject("SELECT display_name FROM app_user WHERE id=?",String.class,author.userId());
        try {root.update("UPDATE app_user SET display_name=? WHERE id=?","합성 변경 표시명",author.userId());var renamed=reports.get(author,one.id(),Map.of());
            ok("합성 변경 표시명".equals(((Map<?,?>)renamed.get("author")).get("displayName")),"report_uses_current_display_name");verified(one,digest,"current_display_name_excluded_from_approval_digest");}
        finally {root.update("UPDATE app_user SET display_name=? WHERE id=?",display,author.userId());}
        one=action(author,one,"archive",id());verified(one,digest,"current_archive_version_excluded_from_digest");
        ok(((Number)one.reply().body().get("version")).longValue()>((Number)registration.get("approvedDocumentVersion")).longValue(),"current_document_version_changed_after_registration");
        ok(verification(one).get("approvedDocumentVersion").equals(registration.get("approvedDocumentVersion"))&&verification(one).get("registeredAt").equals(registration.get("registeredAt")),"registered_metadata_unchanged_after_archive");
        one=action(author,one,"restore",id());verified(one,digest,"restore_preserves_selected_approval_digest");
        final Doc current=one;
        rejected(404,"unrelated_current_user_cannot_read_report",()->reports.get(outsider,current.id(),Map.of()));
        rejected(409,"stale_expected_version_has_no_report_result",()->reports.get(author,current.id(),Map.of("expectedDocumentVersion","1")));
        rejected(404,"nonexistent_revision_not_substituted",()->reports.get(author,current.id(),Map.of("revision","99")));
        try {root.update("UPDATE membership SET active=FALSE WHERE organization_id=? AND user_id=?",scope,second.userId());
            rejected(401,"current_inactive_precedes_old_approval_reply",()->action(second,pending,"approve",approveKey));
            rejected(401,"current_inactive_precedes_report",()->reports.get(second,current.id(),Map.of()));
        } finally {root.update("UPDATE membership SET active=TRUE WHERE organization_id=? AND user_id=?",scope,second.userId());}
        try {root.update("UPDATE membership SET role='MEMBER' WHERE organization_id=? AND user_id=?",scope,manager.userId());
            rejected(404,"report_rechecks_current_role_not_stale_manager_actor",()->reports.get(manager,current.id(),Map.of()));
        } finally {root.update("UPDATE membership SET role='MANAGER' WHERE organization_id=? AND user_id=?",scope,manager.userId());}
        phase("CURRENT_AUTHORIZATION_AND_REPORT_VERSION","IN_PROGRESS");

        Doc two=action(first,action(author,create("새 자기 중복 승인 검증"),"submit",id()),"approve",id());final Doc pendingTwo=two;
        var different=race(()->action(second,pendingTwo,"approve",id()),()->action(second,pendingTwo,"approve",id()));
        ok(different.stream().filter(x->x.status()==200).count()==1&&different.stream().filter(x->x.status()==412).count()==1&&count("approval_verification",two.id())==1,"different_keys_final_approval_exact_success_and_version_conflict_one_registration");
        two=new Doc(two.id(),different.stream().filter(x->x.status()==200).findFirst().orElseThrow().reply());
        var oldRegistry=root.queryForMap("SELECT * FROM approval_verification WHERE organization_id=? AND document_id=? AND revision=1",scope,two.id());
        try {root.update("DELETE FROM approval_verification WHERE organization_id=? AND document_id=? AND revision=1",scope,two.id());var legacy=verification(two);
            ok("UNREGISTERED".equals(legacy.get("status"))&&legacy.get("digest")==null&&legacy.get("verificationId")==null&&legacy.get("schemaVersion")==null&&legacy.get("approvedDocumentVersion")==null,"own_legacy_simulation_missing_registry_not_approved_fingerprint");
            verification(two);ok(count("approval_verification",two.id())==0,"legacy_read_does_not_backfill_registration");
        } finally {restoreRegistry(two.id(),oldRegistry);}
        verified(two,oldRegistry.get("digest").toString(),"exact_registry_restoration_verified");
        try {main.update("UPDATE approval_verification SET digest=digest WHERE organization_id=? AND document_id=?",scope,two.id());throw new AssertionError("runtime_registry_update_allowed");}
        catch(org.springframework.dao.DataAccessException expected){checks.add("runtime_verification_update_denied_on_existing_own_row");}
        phase("DIFFERENT_KEY_AND_LEGACY_CASES","IN_PROGRESS");

        Doc archived=action(author,one,"archive",id());String purgeKey=id();String beforePurge=projection();
        try(Connection blocker=adminSource.getConnection()) {blocker.setAutoCommit(false);
            try {try(var statement=blocker.prepareStatement("SELECT verification_id FROM approval_verification WHERE organization_id=? AND document_id=? AND revision=1 FOR UPDATE")){
                    statement.setString(1,scope);statement.setString(2,one.id());try(var rows=statement.executeQuery()){ok(rows.next(),"own_registration_row_locked_for_purge_fault");}}
                long start=System.nanoTime();rejected(503,"own_registry_delete_lock_failure503",()->purge(archived,purgeKey));purgeBlockedMillis=(System.nanoTime()-start)/1_000_000;
            } finally {blocker.rollback();}
        }
        ok(beforePurge.equals(projection()),"failed_purge_all_thirteen_domain_projection_rollback");
        phase("PURGE_ROW_LOCK_ROLLBACK","IN_PROGRESS");
        var deleted=purge(archived,purgeKey);ok(((Number)deleted.body().get("deletedVerifications")).intValue()==1&&count("approval_verification",one.id())==0&&count("submission",one.id())==0,"purge_removes_source_and_one_registration");
        rejected(404,"purged_report_not_readable",()->reports.get(author,current.id(),Map.of()));
        var scrubbed=action(second,pending,"approve",approveKey).reply();
        ok(scrubbed.status()==410&&scrubbed.body().keySet().equals(Set.of("id","deleted"))&&Boolean.TRUE.equals(scrubbed.body().get("deleted")),"old_approval_reply_scrubbed_exact_two_fields");
        for(var row:root.queryForList("SELECT user_id,request_key,response_status,response_json,etag FROM idempotency_record WHERE organization_id=? AND document_id=?",scope,one.id())){
            if(purgeKey.equals(row.get("request_key"))&&manager.userId().equals(row.get("user_id")))continue;
            var reply=JSON.readTree(row.get("response_json").toString());
            if(((Number)row.get("response_status")).intValue()!=410||reply.size()!=2||!reply.path("deleted").asBoolean()||!one.id().equals(reply.path("id").asText())||row.get("etag")!=null)throw new AssertionError("old_reply_not_fully_scrubbed");
        }checks.add("all_prior_document_replies_scrubbed_not_only_selected_410_rows");
        ok(purge(archived,purgeKey).replay(),"same_purge_key_replays_once");
        try {root.update("UPDATE membership SET role='MEMBER' WHERE organization_id=? AND user_id=?",scope,manager.userId());
            rejected(403,"current_manager_permission_checked_before_cached_purge",()->purge(archived,purgeKey));
        } finally {root.update("UPDATE membership SET role='MANAGER' WHERE organization_id=? AND user_id=?",scope,manager.userId());}
        phase("PURGED_AND_OLD_REPLIES_SCRUBBED","IN_PROGRESS");
        cleanup();ok(baseline.equals(projection()),"original_thirteen_domain_tables_exact_after_owned_cleanup");
        phase("CLEANED_BASELINE_EXACT","SELECTED_CASES_PASS");
        var result=new LinkedHashMap<String,Object>();result.put("result","PASS");result.put("cases",checks);result.put("checks",checks.size());
        result.put("scope","selected current-source native verification acceptance; not original53 wholesale, HTTP, PDF, admission or whole campaign");
        result.put("newTenant",1);result.put("newDocuments",2);result.put("ddlOrTriggers",false);result.put("globalOrQuotaWindowChanges",false);
        result.put("ownRegistryDeleteLockObservedMillis",purgeBlockedMillis);result.put("sessionLockWaitSeconds",2);
        result.put("directTamperOnlyNewOwnedRows",true);result.put("missingRegistrySimulationNotHistoricalBackfill",true);
        result.put("externalTrustAnchorOrPdfSignatureProven",false);result.put("existingSeedWrites",0);result.put("operatingChanges",0);
        Files.writeString(Path.of("evidence/stage6-verification-acceptance.safe.json"),JSON.writerWithDefaultPrettyPrinter().writeValueAsString(result));
        System.out.println("GROUPWARE_VERIFICATION_ACCEPTANCE_PASS "+checks.size());
    }
    static DataSource bounded(DataSource source) {
        return new AbstractDataSource(){public Connection getConnection()throws SQLException{Connection c=source.getConnection();
            try(var statement=c.createStatement()){statement.execute("SET SESSION innodb_lock_wait_timeout=2");return c;}catch(SQLException failure){c.close();throw failure;}}
            public Connection getConnection(String user,String password)throws SQLException{throw new SQLFeatureNotSupportedException("fixed_runtime_credentials_only");}};
    }
    public static void main(String[] args) throws Exception {
        boolean cleanupOnly=args.length==1&&"--cleanup-owned".equals(args[0]);if(!(args.length==0||cleanupOnly))throw new IllegalArgumentException("fixed_mode_only");
        Stage6Fixture.run();regular(OWNED);if(!cleanupOnly&&Files.exists(OWNED))throw new IllegalStateException("existing_checkpoint_cleanup_only");
        var runtime=bounded(Stage6Fixture.runtime());adminSource=Stage6Fixture.admin();root=new JdbcTemplate(adminSource);main=new JdbcTemplate(runtime);fixture=RuntimeConfig.value("FIXTURE_ID");
        var managerTx=new JdbcTransactionManager(runtime);demo=new DemoService(main,managerTx,JSON);demo.timer.shutdownNow();demo.timer.awaitTermination(3,TimeUnit.SECONDS);
        service=new GroupwareService(main,managerTx,JSON);reports=new DocumentReport(service,managerTx,new ReportPdf());
        Path lockPath=Path.of("evidence/stage6-verification-owned.lock");regular(OWNED);regular(lockPath);try(var channel=FileChannel.open(lockPath,StandardOpenOption.CREATE,StandardOpenOption.WRITE);var lock=channel.tryLock()){
            if(lock==null)throw new IllegalStateException("single_owned_test_worker_required");
            try {if(cleanupOnly){if(!Files.isRegularFile(OWNED)||Files.size(OWNED)>65536)throw new IllegalStateException("bounded_owned_checkpoint_required");checkpoint=(ObjectNode)JSON.readTree(Files.readAllBytes(OWNED));
                    ok("GROUPWARE_VERIFICATION_ACCEPTANCE_OWNED_V1".equals(checkpoint.path("kind").asText())&&fixture.equals(checkpoint.path("fixtureId").asText()),"cleanup_same_fixed_fixture_checkpoint");
                    ok(checkpoint.path("visitorHash").asText().matches("[a-f0-9]{64}")&&checkpoint.path("documentIds").isArray()&&checkpoint.path("documentIds").size()<=2,"cleanup_checkpoint_hash_and_bounded_ids");
                    checkpointAccepted=true;
                    space=checkpoint.path("spaceId").asText(null);scope=checkpoint.path("scopeId").asText(null);cleanup();System.out.println("GROUPWARE_VERIFICATION_OWNED_CLEANUP_ONLY");
                }else run();
            }catch(Throwable failure){String label=failure.getMessage()!=null&&failure.getMessage().matches("[a-z0-9_]{1,150}")?failure.getMessage():"private_details_suppressed";
                if(checkpointAccepted)try{phase(checkpoint.path("phase").asText("STOPPED"),"FAIL");}catch(Exception ignored){/* Preserve original failure; cleanup remains independent. */}
                System.err.println("GROUPWARE_VERIFICATION_STOP label="+label+" completedAssertions="+checks.size());throw new IllegalStateException("verification_acceptance_failed");
            }finally{try{if(!cleaned)cleanup();}finally{demo.stop();}}
        }
    }
}
