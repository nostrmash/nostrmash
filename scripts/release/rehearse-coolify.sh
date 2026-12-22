#!/usr/bin/env bash
set -euo pipefail

test "${GITHUB_ACTIONS:-}" = true
test "${RUNNER_ENVIRONMENT:-}" = github-hosted
test "${GITHUB_REF_NAME:-}" = ops/rollback-release-rotation-rehearsal
test ! -e /data/coolify

root=$(mktemp -d)
compose_dir=/data/coolify/source
compose=(docker compose --env-file "$compose_dir/.env" -f "$compose_dir/docker-compose.yml" -f "$compose_dir/docker-compose.prod.yml")
cleanup() {
    if test -f "$root/ssh.pid"; then sudo kill "$(cat "$root/ssh.pid")" || true; fi
    if test -f "$compose_dir/.env"; then "${compose[@]}" down -v || true; fi
}
trap cleanup EXIT
sudo install -d -o "$USER" "$compose_dir"
# The release worker uses Coolify's UID 9999 on the mounted key store.
sudo install -d -m 700 -o 9999 -g 9999 /data/coolify/ssh /data/coolify/ssh/keys /data/coolify/ssh/mux
sudo install -d /run/sshd
ssh-keygen -q -t ed25519 -N '' -f "$root/fixture-transport"
ssh-keygen -q -t ed25519 -N '' -f "$root/fixture-host-key"
cp "$root/fixture-transport.pub" "$root/authorized_keys"
gateway=$(docker network inspect bridge --format '{{(index .IPAM.Config 0).Gateway}}')
cat > "$root/sshd_config" <<EOF
Port 2297
ListenAddress $gateway
HostKey $root/fixture-host-key
PidFile $root/ssh.pid
AuthorizedKeysFile $root/authorized_keys
AllowUsers root
PermitRootLogin prohibit-password
PasswordAuthentication no
KbdInteractiveAuthentication no
AllowTcpForwarding no
PermitTunnel no
UsePAM yes
StrictModes no
EOF
sudo /usr/sbin/sshd -E "$root/sshd.log" -f "$root/sshd_config"
printf '[%s]:2297 %s\n' "$gateway" "$(cut -d ' ' -f 1,2 "$root/fixture-host-key.pub")" > "$root/known_hosts"
ssh -F /dev/null -p 2297 -i "$root/fixture-transport" \
    -o BatchMode=yes -o ConnectTimeout=3 -o IdentitiesOnly=yes -o StrictHostKeyChecking=yes \
    -o UserKnownHostsFile="$root/known_hosts" "root@$gateway" 'docker version --format "{{.Server.Version}}"'

tag=v4.7.13
for file in docker-compose.yml docker-compose.prod.yml; do
    curl -fsS --max-time 20 "https://raw.githubusercontent.com/coollabsio/coolify/$tag/$file" -o "$compose_dir/$file"
done
# Keep all management and notification listeners on the runner only.
sed -i 's|"${APP_PORT:-8000}:8080"|"127.0.0.1:8000:8080"|; s|"${REVERB_PORT:-${SOKETI_PORT:-6001}}:6001"|"127.0.0.1:6001:6001"|; s|"6002:6002"|"127.0.0.1:6002:6002"|' "$compose_dir/docker-compose.prod.yml"
umask 077
cat > "$compose_dir/.env" <<EOF
APP_ID=$(openssl rand -hex 12)
APP_NAME=Coolify
APP_KEY=base64:$(openssl rand -base64 32)
DB_USERNAME=coolify
DB_PASSWORD=$(openssl rand -hex 24)
REDIS_PASSWORD=$(openssl rand -hex 24)
PUSHER_APP_ID=$(openssl rand -hex 12)
PUSHER_APP_KEY=$(openssl rand -hex 24)
PUSHER_APP_SECRET=$(openssl rand -hex 24)
ROOT_USERNAME=DisposableQualification
ROOT_USER_EMAIL=qualification@example.invalid
ROOT_USER_PASSWORD=FixtureP@ss$(openssl rand -hex 24)
REGISTRY_URL=docker.io
LATEST_IMAGE=4.7.13@sha256:2a6d994513284cae8b5d8a07ae02f981d78fd286e096a0157a2fd38e482191f4
EOF
docker network create coolify >/dev/null
"${compose[@]}" up -d
for (( attempt=0; attempt<60; attempt++ )); do
    if curl -fsS --max-time 2 http://127.0.0.1:8000/api/health >/dev/null; then break; fi
    sleep 2
done
curl -fsS --max-time 3 http://127.0.0.1:8000/api/health >/dev/null

host_key=$(cut -d ' ' -f 1,2 "$root/fixture-host-key.pub")
fixture_transport=$(base64 -w0 "$root/fixture-transport")
docker exec -i -e NM_FIXTURE_HOST_KEY="$host_key" -e NM_FIXTURE_TRANSPORT="$fixture_transport" coolify php > "$root/bootstrap.json" <<'PHP'
<?php
require '/var/www/html/vendor/autoload.php';
$app=require '/var/www/html/bootstrap/app.php';
$app->make(Illuminate\Contracts\Console\Kernel::class)->bootstrap();
try {
    $settings=App\Models\InstanceSettings::findOrFail(0);
    $settings->forceFill(["is_api_enabled"=>true,"is_registration_enabled"=>false])->save();
    $key=App\Models\PrivateKey::find(0);
    if (!$key) {
        $key=(new App\Models\PrivateKey)->forceFill(["team_id"=>0,"name"=>"Hosted fixture transport"]);
    }
    $key->forceFill(["private_key"=>base64_decode(getenv('NM_FIXTURE_TRANSPORT'), true)])->save();
    $server=(new App\Models\Server)->forceFill(["team_id"=>0,"name"=>"Hosted qualification server",
        "ip"=>"host.docker.internal","port"=>2297,"user"=>"root","private_key_id"=>$key->id,
        "proxy"=>App\Data\ServerMetadata::from(["type"=>App\Enums\ProxyTypes::TRAEFIK->value,
            "status"=>App\Enums\ProxyStatus::EXITED->value])]);
    $server->save();
    $server->settings->forceFill(["is_reachable"=>true,"is_usable"=>true,"force_disabled"=>false,"ssh_host_key"=>getenv('NM_FIXTURE_HOST_KEY'),
        "ssh_host_key_source"=>"manual","ssh_host_key_trusted_at"=>now(),"is_ssh_host_key_check_enforced"=>true])->save();
    if (!$server->fresh()->isFunctional() || $server->destinations()->isEmpty()) {
        throw new RuntimeException("disposable server or destination is not ready");
    }
    $version=instant_remote_process(['docker version --format "{{.Server.Version}}"'], $server->fresh(),
        throwError: false, timeout: 8, maxAttempts: 1);
    if (!preg_match('/^\d+\.\d+[\d.]*$/', trim($version ?? ''))) {
        throw new RuntimeException("the disposable Coolify controller cannot reach its Docker server");
    }
    $project=App\Models\Project::create(["name"=>"Disposable exact release fixture","team_id"=>0,"uuid"=>new_public_id()]);
    // The upstream first-login seeder can depend on an external password
    // reputation service. This local controller uses an API token only.
    $user=App\Models\User::find(0);
    if (!$user) {
        $user=(new App\Models\User)->forceFill(["id"=>0,"name"=>"Disposable qualification",
            "email"=>"qualification@example.invalid","password"=>Illuminate\Support\Facades\Hash::make(bin2hex(random_bytes(24)))]);
        $user->save();
        $user->teams()->syncWithoutDetaching([0=>["role"=>"owner"]]);
    }
    $token=$user->createToken("disposable qualification",["root"],now()->addMinutes(15),0);
    echo json_encode(["token"=>$token->plainTextToken,"project"=>$project->uuid,"server"=>$server->uuid,
        "environment"=>$project->environments()->firstOrFail()->uuid]).PHP_EOL;
} catch (Throwable $e) {
    $model=$e instanceof Illuminate\Database\Eloquent\ModelNotFoundException ? $e->getModel() : '';
    $fixtureMessages = ["disposable server or destination is not ready", "the disposable Coolify controller cannot reach its Docker server"];
    $reason = in_array($e->getMessage(), $fixtureMessages, true) ? $e->getMessage() : '';
    fwrite(STDERR, get_class($e).' '.$model.' at '.basename($e->getFile()).':'.$e->getLine().' '.$reason.PHP_EOL);
    exit(1);
}
PHP

openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj '/CN=localhost' \
    -addext 'subjectAltName=DNS:localhost' -keyout "$root/tls.key" -out "$root/tls.crt" 2>/dev/null
SSL_CERT_FILE="$root/tls.crt" python3 -B scripts/release/rehearse-coolify.py "$root" "$1" "$GITHUB_SHA"
