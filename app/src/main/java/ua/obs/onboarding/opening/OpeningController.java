package ua.obs.onboarding.opening;

import jakarta.servlet.http.HttpServletRequest;
import ua.obs.onboarding.network.ClientIpResolver;
import java.util.Base64;
import java.util.UUID;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import ua.obs.onboarding.opening.OpeningModels.*;
import ua.obs.onboarding.opening.OpeningProvider.Operation;

@RestController
@RequestMapping("/api/public/v1/account-opening")
public class OpeningController {
    private final OpeningService service;
    private final ClientIpResolver addresses;
    public OpeningController(OpeningService service,ClientIpResolver addresses) { this.service=service; this.addresses=addresses; }
    @GetMapping("/catalog") public Catalog catalog() { return service.catalog(); }
    @PostMapping("/sessions") public SessionResponse start(@RequestBody StartSession input,@RequestHeader(value="Idempotency-Key",required=false) String key,HttpServletRequest request) { return service.start(input,key,addresses.resolve(request)); }
    @PostMapping("/sessions/verify") public SessionResponse verify(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody VerifySession input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.verify(token(auth),input,key); }
    @GetMapping("/application") public ApplicationView application(@RequestHeader(value="Authorization",required=false) String auth) { return service.get(token(auth)); }
    @PutMapping("/application/selection") public ApplicationView selection(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody ChangeSelection input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.selection(token(auth),input,key); }
    @PutMapping("/application/questionnaire") public ApplicationView questionnaire(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody ChangeQuestionnaire input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.questionnaire(token(auth),input,key); }
    @PostMapping("/application/documents") public ApplicationView upload(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody UploadDocument input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.upload(token(auth),input,key); }
    @DeleteMapping("/application/documents/{id}") public ApplicationView deleteDocument(@RequestHeader(value="Authorization",required=false) String auth,@PathVariable UUID id,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.deleteDocument(token(auth),id,input,key); }
    @GetMapping("/application/documents/{id}") public ResponseEntity<byte[]> document(@RequestHeader(value="Authorization",required=false) String auth,@PathVariable UUID id) {
        Document document=service.document(token(auth),id);
        return ResponseEntity.ok().contentType(MediaType.APPLICATION_PDF).header(HttpHeaders.CONTENT_DISPOSITION,"attachment; filename=\"document-"+id+".pdf\"")
            .header(HttpHeaders.CACHE_CONTROL,"no-store").header("X-Content-Type-Options","nosniff").body(Base64.getDecoder().decode(document.contentBase64()));
    }
    @PostMapping("/application/identity") public ApplicationView identity(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.START_IDENTITY); }
    @PostMapping("/application/identity/poll") public ApplicationView identityPoll(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.POLL_IDENTITY); }
    @PostMapping("/application/documents/generate") public ApplicationView generate(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.GENERATE_DOCUMENTS); }
    @PostMapping("/application/signing") public ApplicationView signing(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.START_SIGNING); }
    @PostMapping("/application/signing/poll") public ApplicationView signingPoll(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.POLL_SIGNING); }
    @PostMapping("/application/submit") public ApplicationView submit(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.operation(token(auth),input,key,Operation.SUBMIT_REVIEW); }
    @PostMapping("/application/status") public ApplicationView status(@RequestHeader(value="Authorization",required=false) String auth,@RequestBody RevisionRequest input,@RequestHeader(value="Idempotency-Key",required=false) String key) { return service.status(token(auth),input,key); }
    private static String token(String auth) {
        if(auth==null||!auth.startsWith("Bearer ")) throw new OpeningException(HttpStatus.UNAUTHORIZED,"APPLICANT_SESSION_REQUIRED"); return auth.substring(7);
    }
}
