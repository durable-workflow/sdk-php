<?php

use App\Http\Controllers\WorkflowController;
use Illuminate\Support\Facades\Route;

Route::middleware('example')->group(function (): void {
    Route::post('workflows', [WorkflowController::class, 'start']);
    Route::get('workflows/{id}', [WorkflowController::class, 'status']);
    Route::post('workflows/{id}/signal', [WorkflowController::class, 'signal']);
    Route::post('workflows/{id}/query', [WorkflowController::class, 'query']);
    Route::post('workflows/{id}/cancel', [WorkflowController::class, 'cancel']);
});
