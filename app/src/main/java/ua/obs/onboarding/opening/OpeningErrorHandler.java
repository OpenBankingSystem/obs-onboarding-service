package ua.obs.onboarding.opening;

import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import ua.obs.onboarding.opening.OpeningModels.ErrorResponse;

@RestControllerAdvice(assignableTypes=OpeningController.class)
class OpeningErrorHandler {
    @ExceptionHandler(OpeningException.class) ResponseEntity<ErrorResponse> opening(OpeningException failure) {
        return ResponseEntity.status(failure.status()).body(new ErrorResponse(failure.code(),failure.code()));
    }
    @ExceptionHandler({HttpMessageNotReadableException.class,IllegalArgumentException.class}) ResponseEntity<ErrorResponse> malformed(Exception failure) {
        return ResponseEntity.badRequest().body(new ErrorResponse("INVALID_REQUEST","INVALID_REQUEST"));
    }
}
