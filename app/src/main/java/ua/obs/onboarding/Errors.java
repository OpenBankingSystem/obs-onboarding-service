package ua.obs.onboarding;
import com.google.protobuf.Any;
import com.google.rpc.ErrorInfo;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.protobuf.StatusProto;
final class Errors {
    private Errors() { }
    static StatusRuntimeException failure(Status status, String reason) {
        return StatusProto.toStatusRuntimeException(com.google.rpc.Status.newBuilder().setCode(status.getCode().value())
                .setMessage("Onboarding operation rejected").addDetails(Any.pack(ErrorInfo.newBuilder()
                        .setDomain("obs.onboarding.v1").setReason(reason).build())).build());
    }
    static StatusRuntimeException invalid() { return failure(Status.INVALID_ARGUMENT, "INVALID_REQUEST"); }
}
