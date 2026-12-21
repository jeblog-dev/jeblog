# jeblog

When a container in your Kubernetes cluster crashes, jeblog collects its last
log lines before they are gone and sends them where you will see them:
Slack, email, Opsgenie, Jira Service Management, or your log pipeline. It
does the same for Kubernetes events.

- **Crash logs.** The last lines a container wrote before it died, together
  with the exit code, the reason (`OOMKilled`, `Error`, ...), the restart
  count, the node and the workload the pod belongs to.
- **Events.** `Warning` events by default: failed scheduling, failed probes,
  image pull errors, back-offs.
- **Routing.** Send all events to one channel, everything from a namespace to
  another, and one particular deployment to a third.
- **No lost records.** Two replicas watch the cluster at the same time. Each
  record is delivered by one of them, and if that one dies in the middle, the
  other finishes the job. A destination that is down gets the record when it
  is back.

## Install

```sh
helm repo add jeblog https://jeblog-dev.github.io/jeblog
helm install jeblog jeblog/jeblog --namespace jeblog --create-namespace
```

The chart is also published as an OCI artifact:

```sh
helm install jeblog oci://ghcr.io/jeblog-dev/charts/jeblog --namespace jeblog --create-namespace
```

The image is `ghcr.io/jeblog-dev/jeblog`; `docker pull ghcr.io/jeblog-dev/jeblog:dev`
gets the newest build.

Out of the box jeblog writes every record to its standard output as a line of
JSON. To see it work, crash something, wait until it has failed, and read the
logs of all replicas: each record is delivered by one of them.

```sh
kubectl run jeblog-test --restart=Never --image=busybox -- sh -c 'echo "about to fail"; exit 1'
kubectl wait --for=jsonpath='{.status.phase}'=Failed pod/jeblog-test --timeout=60s
kubectl logs --namespace jeblog --selector app.kubernetes.io/name=jeblog --tail=-1 --prefix | grep jeblog-test
kubectl delete pod jeblog-test
```

Delete the pod only afterwards: a pod that is being deleted is not reported.

The chart and jeblog are versioned separately. Which version of jeblog runs
is decided by `image.tag`; see [Images and versions](#images-and-versions).

## Configuration

The whole configuration lives in the `config` section of the chart's
`values.yaml`. Secrets do not: wherever a password, a token or a webhook
address is needed, write `${NAME}` and provide `NAME` through a Secret.

```yaml
# values.yaml
config:
  cluster: production
  sinks:
    - name: stdout
      type: stdout
    - name: slack-ops
      type: slack
      slack:
        token: ${SLACK_TOKEN}
        channel: "#ops-alerts"
    - name: slack-shop
      type: slack
      slack:
        token: ${SLACK_TOKEN}
        channel: "#shop-alerts"
  routes:
    - name: everything
      sinks: [stdout]
    - name: checkout
      match:
        namespaces: [shop]
        workloads: [Deployment/checkout]
      sinks: [slack-shop]
    - name: events
      match:
        kinds: [event]
      sinks: [slack-ops]
      throttle: 10m

secret:
  existingSecret: jeblog-env-vars
```

Every key of the Secret becomes an environment variable:

```sh
kubectl create secret generic jeblog-env-vars --namespace jeblog \
  --from-literal=SLACK_TOKEN=xoxb-...
```

There are three ways to provide the variables:

| Value | Use it when |
| --- | --- |
| `secret.existingSecret` | You manage the Secret yourself: Sealed Secrets, External Secrets, `kubectl`. |
| `secret.values` | You want the chart to create the Secret, from values you pass with `--set-string` or an encrypted values file. |
| `extraEnv` | The values are single keys of other Secrets (`valueFrom.secretKeyRef`). |

Values of `secret.values` and `env` have to be strings. In a values file put
numbers and words like `true` in quotes (`SMTP_PASSWORD: "48151623"`): YAML
would otherwise turn them into something else, and the chart refuses them.

A reference is replaced after the file is parsed, so a secret can contain any
character. jeblog refuses to start when a referenced variable is missing,
and when a token, a key or a password is [refused where it is used](#sinks).

[`config.example.yaml`](config.example.yaml) shows every option with comments.

### Sinks

| Type | Delivers to | Needs |
| --- | --- | --- |
| `stdout` | Standard output, one JSON object per line. For Loki, Elasticsearch and other log pipelines. | Nothing. |
| `slack` | A Slack channel. | `token` of a Slack app and `channel`; or a `webhookURL`. |
| `email` | Mailboxes, through an SMTP server. | `host`, `from`, `to`; usually `username` and `password`. |
| `opsgenie` | Opsgenie alerts. | `apiKey` of an API integration; `region: eu` for the EU instance. |
| `jsm` | Jira Service Management Operations alerts. | `apiKey` of an API integration. |

Notes:

- **Slack** is meant to be used with the bot token (`xoxb-...`) of a Slack
  app that has the `chat:write` scope and has been added to the channel. One
  token serves any number of channels, each a sink of its own. An incoming
  webhook (`webhookURL`) works too, but it posts to the one channel it was
  created for, so every channel needs its own.
- **Slack** shows the last 30 log lines by default (`logLines`). Slack limits
  a block of text to 3000 characters; when the logs do not fit, the end is
  kept.
- **Email** uses STARTTLS on port 587 by default; set `tls: tls` for port
  465, `tls: none` for a relay that offers no encryption, and `port` for any
  other port. A password is never sent without encryption, so `tls: none`
  cannot be combined with `username` and `password`, unless the host is
  `localhost`. A recipient the server refuses is logged and the others still
  get the message. Messages about the same container are threaded together.
- **Opsgenie and JSM** give every alert an alias derived from the workload,
  the container and the reason. A container that keeps crashing therefore
  updates one open alert instead of paging on every restart. Set `priority`
  (`P1` to `P5`), `tags` and `responders` per sink.

A replica that starts asks where its sinks send to whether they will be let
in, and does not start when one is refused: the pod fails, and says why in
its log. Otherwise every record for that sink would be refused one by one,
and nothing but the log would show it. In a rolling update the old replicas
stay, and go on delivering. A replica that does not start delivers nothing,
to any sink: when a token is revoked while jeblog runs, the replicas go on,
and the first time they all are restarted at once, after a node is replaced
for one, jeblog stops until the token is put right.

| Sink | What is asked | What stops the start |
| --- | --- | --- |
| `slack` with a `token` | `auth.test`, which posts nothing. | Slack does not know the token, the token is revoked or expired, or the bot is gone. |
| `email` | The greeting, TLS and the login. No mail is sent. | The server refuses the client, the login or TLS for good (a 5xx reply), offers no login that can be used, or no STARTTLS where that is asked for. |
| `opsgenie`, `jsm` | An alert with nothing in it, which the API refuses for its missing message once it has taken the key. No alert is opened. | The API answers 401: it does not know the key. |

Only a sink that a route or `lifecycle.sinks` names is asked. Nothing is
asked of an incoming webhook, which cannot be asked without posting to it.
A Slack API at an `apiURL` of its own is asked at `auth.test` beside it when
the path of the `apiURL` ends in `/chat.postMessage` and it has neither a
query nor a fragment; any other is not asked. Whether the bot may post to the `channel` is not
asked either: asking takes a scope that posting does not need. A wrong
channel, or one the bot was not added to, still shows only when a record is
refused.

A destination that cannot be reached, or that answers anything else, does
not stop the start: it may be back by the time there is a record. The
replica logs a warning and starts. It waits up to 10 seconds for the
answers; a check cut short by that, or by the pod being stopped, gets a
warning too.

jeblog's own diagnostics go to standard error, so standard output carries
nothing but records.

### Routes

Routes are evaluated in order, and every route that matches delivers. A
record that matches several routes reaches each sink once.

```yaml
routes:
  - name: checkout
    match:
      namespaces: [shop]
      workloads: [Deployment/checkout]
    sinks: [slack-shop]
    throttle: 10m
    stop: true
```

| Field | Meaning |
| --- | --- |
| `match` | Which records the route takes. Without it, all of them. |
| `sinks` | Where they go. |
| `throttle` | At most one record per subject in this window. The subject is the workload, the container and the reason, so a crash loop produces one message per window, not one per restart. |
| `stop` | Do not evaluate the routes that follow when this one matches. |

All the conditions of a `match` that are set must hold; a condition holds
when any of its entries does. Entries of `namespaces`, `excludeNamespaces`,
`workloads`, `pods`, `containers`, `reasons` and `hints` are globs, where `*`
matches anything except `/`. `kinds` and `eventTypes` take fixed values. None of
these is case-sensitive; `labels` and `annotations` are matched exactly.
`podYoungerThan` and `eventYoungerThan` are durations, `eventFewerThan` is a
count and a duration; `hours` and `excludeHours` are described
[below](#by-the-time-of-day).

| Condition | Example | Matches |
| --- | --- | --- |
| `kinds` | `[crash]` | `crash` or `event`. |
| `namespaces` | `[shop, team-*]` | The namespace. |
| `excludeNamespaces` | `[kube-*]` | Everything but these namespaces. |
| `workloads` | `[Deployment/checkout, */api]` | The owner of the pod, as `Kind/name`. Pods of a Deployment are matched by the Deployment. An event about another object, such as a CronJob or an autoscaler, is matched by that object. |
| `pods` | `[checkout-*]` | The pod name. |
| `containers` | `[app]` | The container name. |
| `reasons` | `[OOMKilled]` | The termination reason of a crash, or the reason of an event. |
| `messageContains` | `["pull QPS exceeded"]` | Records whose message has one of these in it, in any case. |
| `messageMatches` | `['^Deleted job: jobs\.batch "[^"]+" not found$']` | Records whose message matches one of these regular expressions, in the [syntax of RE2](https://github.com/google/re2/wiki/Syntax). An expression is looked for anywhere in the message unless `^` and `$` anchor it, and minds the case unless it starts with `(?i)`. One that also matches a message with nothing in it is refused, as it would take every record without a message: a crash mostly has none. |
| `eventTypes` | `[Warning]` | The type of an event. |
| `labels` | `{tier: critical}` | Labels of the pod or, for an event about a workload or an autoscaler, of that object; an autoscaler has those of what it scales as well. Exact match. |
| `annotations` | `{example.com/team: payments}` | Annotations of the same object, exact match. |
| `podYoungerThan` | `5m` | Records about a pod that got to its node less than this long before. |
| `eventYoungerThan` | `5m` | Events that first occurred less than this long before: those that have not been going on for long. |
| `eventFewerThan` | `{count: 12, within: 5m}` | Events that have occurred fewer than this many times in this long: those that are not coming thick and fast. |
| `hours` | `["Mon-Fri 09:00-17:00"]` | Records from these parts of the week. |
| `excludeHours` | `["Mon-Fri 09:00-17:00"]` | Records from any other time. |
| `hints` | `[cronjob-*]` | Records that one of these [hints](#hints) is for: the noise jeblog knows by name. |

The top-level `ignore` list takes the same conditions and drops every record
that matches one of its entries.

#### A channel per application or team

A sink is one destination, so a Slack channel is a sink. Name one for each
channel, all with the same token, and let the routes choose:

```yaml
sinks:
  - name: slack-checkout
    type: slack
    slack: {token: "${SLACK_TOKEN}", channel: "#checkout-alerts"}
  - name: slack-payments
    type: slack
    slack: {token: "${SLACK_TOKEN}", channel: "#team-payments"}
  - name: slack-ops
    type: slack
    slack: {token: "${SLACK_TOKEN}", channel: "#ops-alerts"}

routes:
  # One application.
  - name: checkout
    match:
      workloads: ["*/checkout"]
    sinks: [slack-checkout]
    stop: true
  # A group of them: by namespace, or by a label or an annotation of their
  # pods.
  - name: payments
    match:
      namespaces: [payments, billing-*]
    sinks: [slack-payments]
    stop: true
  - name: payments-by-label
    match:
      labels: {team: payments}
    sinks: [slack-payments]
    stop: true
  - name: payments-by-annotation
    match:
      annotations: {example.com/team: payments}
    sinks: [slack-payments]
    stop: true
  # Everything else.
  - name: rest
    sinks: [slack-ops]
```

`stop` keeps a record that found its channel out of the routes below;
without it the record goes to `#ops-alerts` as well. The app behind the token
has to be a member of every channel it posts to.

Labels and annotations are those of the pod when a record is about one, so
set them in the pod template of the workload (`spec.template.metadata`). An
event about a workload itself, or about what scales it, goes by the labels
and annotations of that object: a Deployment, ReplicaSet, StatefulSet,
DaemonSet, Job, CronJob or HorizontalPodAutoscaler. Set them there
(`metadata`) as well, or the events of one application end up in two
places. A ReplicaSet takes its labels from the pod template of its
Deployment, and a Job from the job template of its CronJob.

An autoscaler has the labels and annotations of what it scales
(`spec.scaleTargetRef`) besides its own, when that is one of the kinds
above. Autoscalers are often made by a tool, KEDA for one, that labels them
its own way; like this their events still go where those of the workload
go. Where the autoscaler and its target both have a label, the one of the
autoscaler counts.

The first event about a new object, a Job that cannot make its pods for
one, can reach jeblog before the object does. jeblog then asks the cluster
for the object before it matches the record against anything. An object
that is gone when its event is read, such as a Job that was cleaned up, is
reported without labels. So is everything else: an event about a node or
about an object of another kind has neither labels nor annotations. Match
those by namespace or by name.

#### By the time of day

`hours` and `excludeHours` let the same record go to different places at
different times. Here a crash of the checkout always goes to its channel,
and outside office hours it raises a P1 alert as well:

```yaml
timezone: Europe/Warsaw

sinks:
  - name: slack-checkout
    type: slack
    slack: {token: "${SLACK_TOKEN}", channel: "#checkout-alerts"}
  - name: opsgenie-p1
    type: opsgenie
    opsgenie: {apiKey: "${OPSGENIE_API_KEY}", priority: P1}

routes:
  - name: checkout-after-hours
    match:
      kinds: [crash]
      workloads: ["*/checkout"]
      excludeHours: ["Mon-Fri 09:00-17:00"]
    sinks: [opsgenie-p1]
  - name: checkout
    match:
      workloads: ["*/checkout"]
    sinks: [slack-checkout]
    stop: true
```

The route for the alert comes first and does not `stop`, so the record goes
on to the channel. The priority belongs to the sink: for another priority,
name another sink with the same key.

An entry is days, a time of day, or both:

| Entry | Means |
| --- | --- |
| `Mon-Fri 09:00-17:00` | Monday to Friday, from 9:00 up to 17:00. |
| `Sat,Sun` | The whole of Saturday and Sunday. |
| `22:00-06:00` | Every night. A time of day that ends before it starts runs past midnight. |
| `Fri 22:00-06:00` | The night from Friday to Saturday: a night belongs to the day it starts on. |

The times are those of `timezone`, an IANA name such as `Europe/Warsaw`, and
UTC when it is not set; daylight saving time is followed. What counts is when
the crash or the event happened, not when it is delivered. Public holidays
are not known to jeblog.

#### Hints

Much of what Kubernetes warns about is nothing to act on: a probe that fails
while its pod starts, a node that leaves. jeblog knows the most common of it
by name. A message about such a record ends with a hint, which says what is
usually behind it and what to write to stop hearing of it:

```
Hint: Every kubelet says this once when it starts, before it has measured
the disk. To drop records like this one, add an entry with hints:
[kubelet-starting] to ignore.
```

Nothing is dropped because of a hint; that is for you to decide. The
condition `hints` takes records by the hints that are for them, so one entry
of `ignore` is rid of them:

```yaml
ignore:
  # By name, or by a glob on the names.
  - hints: [kubelet-starting, cronjob-*]
```

| Hint | The records it is for |
| --- | --- |
| `pod-starting` | `Unhealthy`, `FailedMount`, `NetworkNotReady` and `FailedCreatePodSandBox` about a pod that got to its node less than 5 minutes before. |
| `pod-waiting-for-node` | `FailedScheduling` about a pod that was made less than 5 minutes before. Noise only where nodes are added on demand. |
| `kubelet-starting` | `InvalidDiskCapacity`. |
| `image-pulls-held-back` | `Failed` that says "pull QPS exceeded". |
| `node-leaving` | `NodeShutdown`. |
| `daemon-pod-failed` | `FailedDaemonPod`. Noise where nodes come and go; on a node that stays it tells of a pod that was evicted or not let in. |
| `probe-failing-briefly` | `Unhealthy` that first occurred less than 5 minutes before. |
| `autoscaler-without-metrics` | `FailedGetResourceMetric` and `FailedComputeMetricsReplicas` that occurred fewer than 12 times in 5 minutes. |
| `cronjob-job-gone` | `FailedDelete` about a CronJob that says nothing but that the Job was not found. |
| `cronjob-manual-job` | `UnexpectedJob` about a CronJob that first occurred less than an hour before. |
| `karpenter-node-replaced` | `InstanceTerminating` and `TerminationGracePeriodExpiring`, as Karpenter says them. |
| `karpenter-drain-waiting` | `FailedDraining` and `DeletingNodeFailed` that first occurred less than 15 minutes before. |

A hint is for a record only while the record looks like noise. The failed
probe of a pod that has been running for an hour has none, and an entry
with `hints: [pod-starting]` does not drop it. The sections below say what
is behind each of them and show the same conditions written out, to copy
with other numbers.

Like every condition, `hints` works in a route as well, to send what is
probably noise somewhere quieter, and next to other conditions, for the
hints of one namespace only. A record can have more than one hint: a
message shows the first in the order of the table, and `hints` goes by any
of them. `hints: ["*"]` takes whatever has a hint: also `daemon-pod-failed`,
which is not always noise, and also what a later version of jeblog gets a
hint for. Name the hints, and an update does not make jeblog quieter than
it was.

To keep the hints out of the messages, while matching by them goes on
working:

```yaml
hints:
  enabled: false
```

#### Nodes that come and go

Under an autoscaler nodes join and leave all day, and each time the cluster
produces a burst of warnings that mean nothing. A few conditions drop them
without hiding the same warning when it is a real one.

A node that joins: the network plugin is not ready, volumes are not there
yet, the first probes of the pods of every DaemonSet fail. `podYoungerThan`
takes these only about a pod that has just got to its node:

```yaml
ignore:
  - kinds: [event]
    reasons: [Unhealthy, FailedMount, NetworkNotReady, FailedCreatePodSandBox]
    podYoungerThan: 5m
  # Said once by every kubelet that starts, before it has measured the disk.
  - kinds: [event]
    reasons: [InvalidDiskCapacity]
```

The age of a pod is counted from when it was assigned to its node, so a pod
that waited for a new node is new when it gets there; before that, from when
it was created. It is taken at the time of the event. A pod that is still
failing after five minutes is reported then, because its events keep coming.
The first events about a pod can reach jeblog before the pod does; it then
asks the cluster for the pod before it decides. An event about a pod that
is gone by then is not dropped, because nothing says how old the pod was.

The same goes for a pod that waits for a node. With a cluster autoscaler a
pod that does not fit anywhere is not a problem yet: a node is on its way.
A pod that has no node counts from when it was created, so this drops the
`FailedScheduling` of the first minutes and keeps that of a pod that is
still waiting after them:

```yaml
ignore:
  - kinds: [event]
    reasons: [FailedScheduling]
    podYoungerThan: 5m
```

A fresh node also pulls the images of all its pods at once, and the kubelet
holds some of the pulls back. It tries again by itself, so the event says
nothing; the reason, `Failed`, is that of every failed pull, and the message
tells this one apart:

```yaml
ignore:
  - kinds: [event]
    reasons: [Failed]
    messageContains: ["pull QPS exceeded"]
```

A node that leaves: its pods are turned away, the pods of the DaemonSets are
cleaned up, probes fail while pods shut down, and the autoscalers of the
workloads have no metrics for the pods that replace them. `NodeShutdown`
never means anything. `FailedDaemonPod` is noise where nodes come and go
all the time, but a DaemonSet says it of every pod of its own that failed,
also of one that was evicted or not let in on a node that stays, so drop it
only if something else tells you of that. The others mean something when
they go on, and `eventYoungerThan` and `eventFewerThan` take them only
until then:

```yaml
ignore:
  - kinds: [event]
    reasons: [NodeShutdown]
  # Only where nodes come and go all the time, and something else tells of
  # a pod that was evicted or not let in on a node that stays.
  - kinds: [event]
    reasons: [FailedDaemonPod]
  - kinds: [event]
    reasons: [Unhealthy]
    eventYoungerThan: 5m
  - kinds: [event]
    reasons: [FailedGetResourceMetric, FailedComputeMetricsReplicas]
    eventFewerThan:
      count: 12
      within: 5m
  # With Karpenter: what it says about a node it is replacing. A drain that
  # is still failing after a quarter of an hour is worth a look.
  - kinds: [event]
    reasons: [InstanceTerminating, TerminationGracePeriodExpiring]
  - kinds: [event]
    reasons: [FailedDraining, DeletingNodeFailed]
    eventYoungerThan: 15m
```

Kubernetes counts the repeats of an event and remembers when it first
occurred; `eventYoungerThan` compares that with the occurrence at hand. A
probe that has been failing for five minutes is reported at its next
failure; one that recovered in the meantime never is. A container that is
restarted because its liveness probe fails is reported as a crash whatever
happens to the `Unhealthy` events.

That is of no use for what comes back all day. An autoscaler that loses its
metrics for a moment whenever nodes change keeps repeating one and the same
event, and its first occurrence is soon hours old. `eventFewerThan` goes by
how often instead: it takes an event that has occurred fewer than `count`
times in the last `within`, the occurrence at hand included. All the events
about the same object with the same reason are counted together, whatever
their messages say: an autoscaler first says that it is unable to get the
metrics and then that it did not receive any, and both count. An autoscaler
tries every 15 seconds, so with the numbers above it is reported at its
twelfth failure in a row, after not quite three minutes; a gap of a few
attempts is not. Three minutes leave time for a pod that lands on a node
without its image: it has to be scheduled, pulled, started, found ready and
measured before the autoscaler hears of it. An autoscaler with two metrics,
memory besides CPU, says so twice at every attempt and gets there in half
the time; double `count` for it.

The events do not come at that pace for long. The components of Kubernetes
hold their own events back: one gets 25 events of a type about one object
through, whatever their reasons, and then one every five minutes, with the
allowance growing back at that rate. An autoscaler without metrics spends
two of them on every attempt, one for each of its reasons, and is cut off
after three minutes. It goes on counting, though, and the next event that
gets through says how often it happened in the meantime; jeblog counts
those as well. So nothing is lost, but it comes late:

- A `count` of up to 12 is reached at the pace of the autoscaler. A higher
  one is reached when the next event gets through, five minutes into the
  failure or later: nothing tells three minutes from five.
- An autoscaler that used its allowance up on one failure is heard of only
  every five minutes in the next one, for up to two hours. With the numbers
  above that failure is reported after up to eight minutes, not three.
- A failure that goes on is reported again every five minutes. Give the
  route a `throttle` to hear of it less often.

`within` can be up to an hour, for a failure that has to go on for longer
or for a low `count` over a long time. A replica that has just started
knows how often an event occurred before, and not when: it takes none of
that for recent, and so may report a little late, and not what a replica
that was watching would drop.

Not every event comes one by one. What the scheduler and some others say
is written when it first happens, when it happens again, and from then on
only every half hour, with the count of what happened in between. A
`count` of more than 2 is reached late for those, so `eventFewerThan` is
of little use for `FailedScheduling`; `podYoungerThan` serves there.

What is left after that is not passing. An event that has been counted
thirty times is a condition, not a blip: an autoscaler that keeps saying it
has no metrics has pods that are not ready, or a metrics server that does not
see them. Either that is worth fixing, or it is a state you know and accept.
Then name what it is about and drop it for good:

```yaml
ignore:
  - kinds: [event]
    workloads: [HorizontalPodAutoscaler/keda-hpa-*]
    reasons: [FailedGetResourceMetric, FailedComputeMetricsReplicas]
```

#### CronJobs

The controller of CronJobs raises two warnings where nothing is wrong, in
any cluster that has CronJobs.

`FailedDelete`, with the message `Deleted job: jobs.batch "report-29958632"
not found`. A CronJob keeps as many finished Jobs as its history limits
allow and deletes the rest. When its Jobs have `ttlSecondsAfterFinished` as
well, or somebody cleans up by hand, the CronJob finds some of them gone
already. They were to go, so nothing is lost. It is said about another Job
each time, so a `throttle` does not hold it back for long. A delete that
really fails has the same reason, and its message can say "not found" too:
of the service of an admission webhook, or of a role. So the entry takes
the whole message, with `messageMatches`, and not a part of it.

`UnexpectedJob`, with the message `Saw a job that the controller did not
create or forgot`. Somebody started a Job by hand, with `kubectl create job
--from=cronjob/report`. Such a Job belongs to the CronJob, which did not
start it and says so every time it looks, until the Job has finished. Most
of the time that is all there is to it. But the CronJob does not count such
a Job as one of its own: with `concurrencyPolicy: Forbid` it starts the
next run beside it. And it says the same of a Job it lost track of, or of
one that an earlier CronJob of the same name left behind, which may never
finish. So the entry drops it for a while, not for good.

```yaml
ignore:
  - kinds: [event]
    reasons: [FailedDelete]
    workloads: [CronJob/*]
    messageMatches: ['^Deleted job: jobs\.batch "[^"]+" not found$']
  - kinds: [event]
    reasons: [UnexpectedJob]
    workloads: [CronJob/*]
    eventYoungerThan: 1h
```

### Reports about jeblog itself

jeblog says when it starts, so that silence can be told from an outage:

```yaml
lifecycle:
  sinks: [slack-ops]
  debug: false
```

The sinks get one message when jeblog comes up after **no replica had been
running**: a new installation, or the end of an outage of jeblog. The message
says for how long nothing was running and, when that was longer than
`maxAge`, which period went unreported. A replica that restarts while another
one keeps running is not a start and is not announced. However many replicas
start together, the message is sent once.

A **rolling update** is announced too, once, by the first replica that runs
another version or was given another configuration than the replicas it
joins: from which version to which, and whether the configuration changed.
The replicas that follow it say nothing. A restart of the same version with
the same configuration is not an update.

`debug: true` adds a message for every replica that starts or is stopped and
for every record taken over from a replica that died while delivering it. It
shows the replicas covering for each other, and it is noisy.

These reports do not go through the routes, so a start of jeblog never
reaches a channel by accident. An Opsgenie or JSM sink files them with
priority `P5` whatever its own priority is. Without `lifecycle.sinks` they
are only written to the log.

## How the replicas work together

Both replicas are active. There is no leader and no failover delay: each
replica watches pods and events, and fetches the logs of a crashed container
as soon as it sees the crash.

Before a replica delivers a record, it claims it by creating a `Lease` whose
name is derived from the record. Creating an object is atomic, so one replica
wins. The winner delivers, renewing its claim while it works, and marks the
claim as done. The other replica keeps its own copy of the record, logs
included, and checks back: if the claim was neither completed nor renewed
(30 seconds by default), the winner is dead, and the record is taken over.

A replica that starts catches up on the crashes of the last `maxAge` (10
minutes by default); the claims tell it what was already delivered. With
the events it goes by what the replicas before it have said. Every running
replica writes into the heartbeat how far it has come: up to which point in
the stream of events it has dealt with each of them, by dropping its record,
claiming it or delivering it. A replica that starts leaves those events
alone. An event that was dropped must not be judged a second time: the pod
it was about may be gone by now, and with it the reason to drop it.

Everything else that is no older than `maxAge` the starting replica judges
itself: what was written while no replica was running, also when it tells
of something that occurred before; what a replica had not got to when it
was stopped or died; and all of it when nobody has said anything, as on the
first start or after an update from a version that did not say. It also
keeps every record that is claimed and not delivered, however old, because
the replica that has it may be on its way out: a record that waits for a
sink to come back survives a rollout this way, and the restart of every
replica too.

A replica says how far it has come with every heartbeat, a third of
`ha.claimTTL` apart (10 seconds by default), and once more when it is
stopped. A replica that starts while another is running waits for that
word before it reads the events, so it is ready up to that much later. What
a replica dealt with after its last word and before it died is judged
again by the next one.

What a replica has said holds for the types of events it collected. A
replica that collects more than the ones before it looks back the whole of
`maxAge`. A change of the `ignore` entries or of the routes applies to what
occurs from then on: events that were judged by the rules of their time are
not judged again by the new ones.

Once it runs, a replica reports what changes, however long a record has to
wait for its turn. Crashes go before events, because their logs do not
keep.

When a sink refuses a record, for example because Slack is down, the replica
keeps the record and its claim. It tries again after 30 seconds, then after
1, 2 and 5 minutes, and from then on every 5 minutes, for an hour, and only
the sinks that have not taken the record yet. After an hour, or when the
sink says that trying again cannot help (bad credentials, a channel that
does not exist), the record is given up for that sink and the log says so.

What this guarantees, and what it does not:

- A record is delivered **at least once** as long as one replica is alive and
  the sink comes back within the hour. It is delivered exactly once unless a
  replica dies or is stopped between sending a message and recording that it
  did. The other replica then sends the record again, to every sink of the
  record: it cannot know which ones already have it.
- When no replica is left, a record that was claimed and not delivered waits
  for the next one to start: its claim is kept for `maxAge` and five minutes
  more. The record of a crash is made again from the pod, so only while the
  pod is there and still shows that crash. The record of an event is made
  again from the event, so only for as long as Kubernetes keeps that (an
  hour by default), and only of its latest occurrence: if the event occurred
  again in the meantime and a `throttle` held that occurrence back, nothing
  is delivered until the window ends.
- If the API server cannot be reached for claims, records are delivered
  anyway. A duplicate is better than a lost crash.
- A route's `throttle` window belongs to the record that opened it. That
  record gets through, also when it has to be retried or taken over; the
  other records about the same subject are held back until the window ends.
- At most 500 records wait for a sink at a time, so that a long outage does
  not exhaust the memory. Beyond that, records for the failing sink are given
  up at once.
- Replicas decide that a claim has expired by their own clocks. Keep the
  clocks of the nodes in step, as NTP does; a difference of many seconds
  makes replicas take records over from each other and deliver them twice.
- Kubernetes keeps the logs of the current and of the previous instance of a
  container. If a container crashes twice before any replica reads the logs
  of the first crash, those are gone; the record is still delivered, saying
  so. The same holds for a pod that is deleted right after it crashed.
- A pod that is being deleted is not reported: its containers are stopped on
  purpose. Neither is a pod that Kubernetes took down as a whole (evicted,
  preempted, or on a node that shut down), nor a sidecar stopped because its
  pod had finished. Set `crashes.includeDisruptions: true` to get those too,
  for example while looking into evictions; the record then says that the pod
  was stopped on purpose, and why. The `Warning` events Kubernetes writes
  about an eviction are delivered as events either way.

The claims live in jeblog's own namespace, carry the labels
`app.kubernetes.io/managed-by=jeblog` and `app.kubernetes.io/instance` (the
name of the release), and are removed a minute after they expire; a claim
that was not done is kept for `maxAge` and five minutes more. Two releases may
share a namespace: each sees only its own leases. Outside the chart, give
each installation its own `--instance`.

The running replicas also keep one Lease, `<release>-heartbeat`, fresh between
them. A replica that starts watches it: if somebody renews it, the replica
has joined a running service; if nobody does until it expires (`ha.claimTTL`,
30 seconds by default), jeblog was down, and the replica that takes the
heartbeat over [announces the start](#reports-about-jeblog-itself). A replica
that dies without warning is reported by the other one like any crashed pod.
The heartbeat also carries, in the annotation `jeblog.dev/events-settled`,
how far each replica has come with the events, as described above.

## Permissions

Read access to pods, pod logs, events and the workloads that events are
about in the whole cluster, and write access to Leases in its own namespace.
Nothing else.

| Access | What for |
| --- | --- |
| `pods`: get, list, watch (cluster) | Seeing containers terminate; naming the workload, node and labels in a record about a pod. `get` is for a pod so new that its first event came before it. |
| `pods/log`: get (cluster) | The last log lines of a crashed container. |
| `events`: get, list, watch (cluster) | The events. Not needed with `events.enabled: false`. |
| `deployments`, `replicasets`, `statefulsets`, `daemonsets` (apps), `jobs`, `cronjobs` (batch), `horizontalpodautoscalers` (autoscaling): get, list, watch (cluster) | The labels and annotations of what an event is about when that is not a pod; `get` for an object whose first event came before it. Only the metadata is asked for; an autoscaler is read whole, for what it scales, and nothing else of it is kept. Not needed with `events.enabled: false`. |
| `leases`: get, list, create, update, delete (own namespace) | How the replicas agree on which of them delivers a record, and the heartbeat. |

Without access to Leases jeblog still delivers, and says so in its log, but
the replicas cannot coordinate: with more than one, every record arrives
once per replica.

Without access to the workloads jeblog runs as well. It says in its log
which kinds it may not read, and events about those carry no labels, so a
route that matches by label does not take them.

## Running it without the chart

The image is all jeblog needs; the chart only arranges the following, which
your own manifests or chart template have to provide instead.

The permissions, here for a service account `jeblog` in the namespace
`jeblog`:

```yaml
apiVersion: v1
kind: ServiceAccount
metadata:
  name: jeblog
  namespace: jeblog
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: jeblog
rules:
  - apiGroups: [""]
    resources: [pods, events]
    verbs: [get, list, watch]
  - apiGroups: [""]
    resources: [pods/log]
    verbs: [get]
  - apiGroups: [apps]
    resources: [deployments, replicasets, statefulsets, daemonsets]
    verbs: [get, list, watch]
  - apiGroups: [batch]
    resources: [jobs, cronjobs]
    verbs: [get, list, watch]
  - apiGroups: [autoscaling]
    resources: [horizontalpodautoscalers]
    verbs: [get, list, watch]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRoleBinding
metadata:
  name: jeblog
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: jeblog
subjects:
  - kind: ServiceAccount
    name: jeblog
    namespace: jeblog
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: jeblog
  namespace: jeblog
rules:
  - apiGroups: [coordination.k8s.io]
    resources: [leases]
    verbs: [get, list, create, update, delete]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: jeblog
  namespace: jeblog
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: jeblog
subjects:
  - kind: ServiceAccount
    name: jeblog
    namespace: jeblog
```

And the workload. What matters is marked; the rest is up to you.

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: jeblog
  namespace: jeblog
spec:
  replicas: 2                              # one works too, without the redundancy
  selector:
    matchLabels:
      app.kubernetes.io/name: jeblog
  template:
    metadata:
      labels:
        app.kubernetes.io/name: jeblog
    spec:
      serviceAccountName: jeblog           # the account with the permissions above
      terminationGracePeriodSeconds: 30    # jeblog takes up to 25s to finish its deliveries
      containers:
        - name: jeblog
          image: ghcr.io/jeblog-dev/jeblog:1.2.3
          args:
            - --config=/etc/jeblog/config.yaml   # this path is the default
            - --instance=jeblog                  # see below
          envFrom:
            - secretRef:
                name: jeblog-env-vars      # every ${NAME} the configuration refers to
          ports:
            - name: http
              containerPort: 8080          # `listen` in the configuration
          livenessProbe:
            httpGet: {path: /healthz, port: http}
          readinessProbe:
            httpGet: {path: /readyz, port: http}   # ready once the caches are filled
          volumeMounts:
            - name: config
              mountPath: /etc/jeblog
              readOnly: true
      volumes:
        - name: config
          configMap:
            name: jeblog                   # with the key config.yaml
```

- **The configuration** is one file, `config.yaml`, in the format of
  [`config.example.yaml`](config.example.yaml). jeblog reads it once, at
  start: restart the pods when it changes (the chart does that with a
  checksum annotation).
- **Secrets** reach jeblog as environment variables, one for every `${NAME}`
  in the configuration. It refuses to start when one is missing, and when
  one is [refused where it is used](#sinks).
- **`--instance`** names the installation in its Leases. Leave the default,
  `jeblog`, unless two installations keep their Leases in the same namespace;
  then give each its own name. All the replicas of one installation must use
  the same.
- **The namespace of the Leases** is the one the pod runs in, taken from the
  service account. `--namespace`, or the environment variable
  `POD_NAMESPACE`, selects another; the Role has to be there.
- **Nothing is written to disk**, and the image runs as the unprivileged
  user 65532, so `readOnlyRootFilesystem: true`, `runAsNonRoot: true` and
  dropping all capabilities work.
- **Metrics** are on the same port under `/metrics`.
- **Updates** should keep a replica running: `maxUnavailable: 0`. Records are
  not lost otherwise either, as a starting replica catches up on what
  happened while none was running, up to `maxAge` back, but they arrive
  late, and events about pods that are gone by then are judged without
  them.

## Metrics

`/metrics` on port 8080. Set `metrics.serviceMonitor.enabled` for the
Prometheus Operator. Counters are incremented by the replica that handled the
record, so `sum()` over the replicas gives the totals.

| Metric | Meaning |
| --- | --- |
| `jeblog_records_total{kind,namespace,reason}` | Crashes and events delivered, and the reports about jeblog itself (`kind="lifecycle"`). |
| `jeblog_records_skipped_total{kind,cause}` | Records not delivered by this replica: `ignored`, `unrouted`, `throttled`, or `peer` (the other replica delivered it). |
| `jeblog_deliveries_total{sink,result}` | Deliveries per sink: `success`, `retry` (failed for now, tried again later) or `error` (given up). |
| `jeblog_throttled_total{route}` | Records held back by a route's throttle. |
| `jeblog_claims_total{result}` | Claims: `acquired`, `in_progress`, `done`, `takeover`, `error`. |
| `jeblog_log_fetch_errors_total` | Crashes whose logs could not be read. |
| `jeblog_queue_length` | Records waiting to be processed. |
| `jeblog_events_unsettled` | Records of events that the replica has made and neither dropped, claimed nor finished. While it stays above zero, the replica does not say that it has come any further with the events, and a replica that starts judges them again. Zero does not prove the opposite: a replica that cannot tell how far it has come, as after the events were restored from a backup, says nothing either, and logs a warning when that begins. |

An alert worth having:

```yaml
- alert: JeblogDeliveriesFailing
  expr: sum by (sink) (rate(jeblog_deliveries_total{result=~"retry|error"}[10m])) > 0
  for: 10m
```

## Images and versions

Images are published to `ghcr.io/jeblog-dev/jeblog` for `linux/amd64` and
`linux/arm64`. Versions follow [Semantic Versioning](https://semver.org) and
are worked out from the git tags, so nobody has to remember what comes next.

| Tag | Built from | Use |
| --- | --- | --- |
| `1.2.3` | A release. Never rebuilt. | Production. |
| `1.2`, `1`, `latest` | The newest release of that line. They move, and only forward: a fix for an older line (`1.2.4` after `1.3.0`) moves `1.2` and nothing else. | Following a line without pinning. |
| `1.3.0-rc.1` | A release candidate. Moves nothing. | Trying the next release. |
| `1.2.4-dev.5.g0a1b2c3` | Every commit on `master` that changes the code: the fifth commit after `1.2.3`, commit `0a1b2c3`. | Testing one particular change. |
| `dev` | The newest of those. It moves. | Always running the latest build. |

Development builds are pre-releases of the next version, so they sort where
they belong (`1.2.3` < `1.2.4-dev.5.g0a1b2c3` < `1.2.4`), and tools that
follow version ranges leave them alone unless told otherwise. An image is
built only when it would differ from the last one: a commit that changes the
documentation, the chart or a test builds nothing, and the newest image stays
the one to run.

Every image comes with a signed statement of which commit and which workflow
of this repository built it. To check one, with the
[GitHub CLI](https://cli.github.com):

```sh
gh attestation verify oci://ghcr.io/jeblog-dev/jeblog:1.2.3 --repo jeblog-dev/jeblog
```

### The chart

The chart has a version of its own, and a new one is published only when the
chart changes. A release of jeblog does not produce a new chart: to run it,
set the tag.

```sh
helm upgrade jeblog jeblog/jeblog --namespace jeblog --reuse-values --set image.tag=1.2.3
```

Without `image.tag` the chart installs the version named by its `appVersion`
(`helm show chart jeblog/jeblog`). In a values file write the tag in quotes
(`tag: "1.10"`): without them it is a number, and the chart refuses it. A full
version is pulled once (`IfNotPresent`); every other tag moves and is pulled
at each start (`Always`), unless `image.pullPolicy` says otherwise.

## Development

```sh
make test     # tests, with the race detector
make lint     # gofmt and go vet
make chart    # lint and render the Helm chart, test the repository script
make build    # bin/jeblog
```

To run against the cluster of your current kubeconfig context, write a
configuration to `config.local.yaml` (ignored by git) and:

```sh
make run
```

`jeblog --config <file> --validate` checks a configuration without
connecting to anything. It also catches addresses and secrets that could
never work, such as a URL without `https://` or a token that ends with a
newline. Whether a token is the right one, only a replica that starts finds
out.

### Releasing

**jeblog.** Run the **Release** workflow from the Actions tab. Leave the
version empty and it is worked out from the tags: the last release with the
patch number raised, or the version of the release candidates that are
waiting. Choose a bump for a new minor or major version, tick *release
candidate* for `X.Y.Z-rc.N`, or type a version when none of that fits; it has
to be `X.Y.Z` or `X.Y.Z-rc.N` too. The first release is `0.1.0` or `1.0.0`.
*Dry run* tests and builds everything without publishing. The workflow tests
the code, pushes the image `X.Y.Z`, tags the commit `vX.Y.Z`, creates the
GitHub release and then moves the image tags that follow releases, each only
when this is the newest release of its line. If a run fails on the way, use
*Re-run failed jobs*. `hack/version.sh release` prints what the next version
would be, `hack/version.sh moving 1.2.4` which tags it would move.

**The chart.** There is nothing to run: a push to `master` that changes
`charts/jeblog` publishes it. The major and minor numbers come from
`Chart.yaml`; the patch number is the number of commits that changed the
chart (`hack/version.sh chart`). To make the chart install a newer jeblog by
default, set `appVersion` in `Chart.yaml`.

**Once.** The first push to `master` creates the branch `gh-pages` with the
Helm repository, but GitHub does not serve it by itself: turn it on under
Settings > Pages > Deploy from a branch > `gh-pages`, `/ (root)`. Until then
`helm repo add` gets a 404, which the summary of the `chart-publish` job
points out; the OCI chart works without it. New packages on `ghcr.io` start
out private; make the image and the chart public in their package settings.

## The name

It comes from *log*. Mostly.

## License

[Apache License 2.0](LICENSE)
