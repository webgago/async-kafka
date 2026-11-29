# Admin

**Topics.** Producing to a topic that does not exist waits `metadata_wait` (60 s) and then raises. An
`Async::Kafka::Admin` creates, lists and deletes topics, so you do not need the Kafka CLI (inside `Sync`, as `Async::Kafka::Admin.open(bootstrap_servers: ...) {|admin| ... }`):

```ruby
admin.create_topic("orders", partitions: 3)
admin.topics
admin.delete_topic("orders")
```
