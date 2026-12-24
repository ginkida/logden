<?php
// Isolated behavioural checks with framework doubles; no Composer or server needed.
namespace Monolog\Handler {
    abstract class AbstractProcessingHandler {}
}

namespace Monolog {
    class LogRecord {
        public $message = 'message';
        public $context = [];
        public $level;
        public $datetime;
        public function __construct() {
            $this->level = new class { public function getName() { return 'ERROR'; } };
            $this->datetime = new \DateTimeImmutable('2026-09-14T10:00:00.123Z');
        }
    }
}

namespace Illuminate\Support\Facades {
    class Http {
        public static $status = 204;
        public static $throw = false;
        public static $request;
        public static function withToken($token) {
            return self::$request = new PendingRequest($token);
        }
    }
    class PendingRequest {
        public $token;
        public $body;
        public $redirects = true;
        public $timeout;
        public $url;
        public function __construct($token) { $this->token = $token; }
        public function withBody($body, $type) { $this->body = $body; return $this; }
        public function withoutRedirecting() { $this->redirects = false; return $this; }
        public function timeout($seconds) { $this->timeout = $seconds; return $this; }
        public function post($url) {
            $this->url = $url;
            if (Http::$throw) { throw new \RuntimeException('secret-token private payload'); }
            return new class { public function status() { return Http::$status; } };
        }
    }
}

namespace App\Logging {
    function error_log($message) {
        $GLOBALS['diagnostics'][] = $message;
        if ($GLOBALS['sinkFails']) { throw new \RuntimeException('sink failed'); }
        return true;
    }
}

namespace {
    function config($key, $default = null) {
        return ['services.logden.project' => 'app', 'services.logden.token' => 'secret-token',
            'services.logden.url' => 'https://logs.internal/'][$key] ?? $default;
    }
    function check($condition, $message) {
        if (!$condition) { throw new \RuntimeException($message); }
    }
    require __DIR__.'/../LoggerGatewayHandler.php';
    $handler = new class extends \App\Logging\LoggerGatewayHandler {
        public function emit($record) { $this->write($record); }
    };
    $GLOBALS['sinkFails'] = false;
    foreach ([204, 200, 202, 301, 307, 401, 503] as $status) {
        $GLOBALS['diagnostics'] = [];
        \Illuminate\Support\Facades\Http::$status = $status;
        $record = new \Monolog\LogRecord();
        $record->context = ['exception' => new \RuntimeException('payment failed')];
        $handler->emit($record);
        $request = \Illuminate\Support\Facades\Http::$request;
        check(!$request->redirects, 'redirects must be disabled');
        check($request->timeout === 2, 'request timeout must be bounded');
        check($request->url === 'https://logs.internal/logs', 'endpoint must be normalized');
        $event = json_decode($request->body, true, 512, JSON_THROW_ON_ERROR)[0];
        check($event['timestamp'] === '2026-09-14T10:00:00.123+00:00', 'record time must survive');
        check($event['context']['exception']['message'] === 'payment failed', 'exception context lost');
        check($GLOBALS['diagnostics'] === ($status === 204 ? [] : ['logden: gateway returned HTTP '.$status]),
            'only 204 may be silent');
    }
    \Illuminate\Support\Facades\Http::$throw = true;
    $GLOBALS['diagnostics'] = [];
    $handler->emit(new \Monolog\LogRecord());
    check($GLOBALS['diagnostics'] === ['logden: delivery failed (RuntimeException)'],
        'transport failure must be reported without exposing secret exception text');
    $GLOBALS['sinkFails'] = true;
    $handler->emit(new \Monolog\LogRecord());
    echo "PHP handler checks passed\n";
}
