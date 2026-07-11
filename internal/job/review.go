package job

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"review-job/internal/conf"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/segmentio/kafka-go"
)

// 评价数据流处理任务

// JobWorker 自定义执行job的结构体，实现 transport.Server
type JobWorker struct {
	kafkaReader *kafka.Reader // kafka reader
	esClient    *ESClient     // ES client
	log         *slog.Logger
}

type ESClient struct {
	*elasticsearch.TypedClient
	index string
}

func NewJobWorker(kafkaReader *kafka.Reader, esClient *ESClient, logger *slog.Logger) *JobWorker {
	return &JobWorker{
		kafkaReader: kafkaReader,
		esClient:    esClient,
		log:         logger,
	}
}

func NewKafkaReader(cfg *conf.Kafka) *kafka.Reader {
	return kafka.NewReader(kafka.ReaderConfig{
		Brokers: cfg.Brokers,
		GroupID: cfg.GroupId, // 指定消费者组id
		Topic:   cfg.Topic,
	})
}

func NewESClient(cfg *conf.Elasticsearch) (*ESClient, error) {
	if cfg == nil {
		return nil, errors.New("elasticsearch config is nil")
	}
	if cfg.ReviewIndex == "" {
		return nil, errors.New("elasticsearch review_index is empty")
	}

	client, err := elasticsearch.NewTypedClient(elasticsearch.Config{
		Addresses: cfg.Addresses,
	})
	if err != nil {
		return nil, err
	}

	return &ESClient{
		TypedClient: client,
		index:       cfg.ReviewIndex,
	}, nil
}

// Msg 定义kafka中接收到的数据
type Msg struct {
	Type     string `json:"type"`
	Database string `json:"database"`
	Table    string `json:"table"`
	IsDdl    bool   `json:"isDdl"`
	Data     []map[string]interface{}
}

// Start kratos程序启动之后会调用的方法
// ctx 是kratos框架启动的时候传入的ctx，是带有退出取消的
func (jw JobWorker) Start(ctx context.Context) error {
	jw.log.Debug("JobWorker start....")
	// 1. 从kafka中获取MySQL中的数据变更消息
	// 接收消息
	for {
		m, err := jw.kafkaReader.ReadMessage(ctx)
		if errors.Is(err, context.Canceled) {
			return nil
		}
		if err != nil {
			jw.log.Error("readMessage from kafka failed", "err", err)
			break
		}
		jw.log.Debug(
			"message received from kafka",
			"topic", m.Topic,
			"partition", m.Partition,
			"offset", m.Offset,
			"key", string(m.Key),
			"value", string(m.Value),
		)
		// 2. 将完整评价数据写入ES
		msg := new(Msg)
		if err := json.Unmarshal(m.Value, msg); err != nil {
			jw.log.Error("unmarshal msg from kafka failed", "err", err)
			continue
		}
		if msg.Table != "review_info" {
			jw.log.Debug("skip non-review_info cdc message", "table", msg.Table, "type", msg.Type)
			continue
		}

		if msg.Type == "INSERT" {
			for idx := range msg.Data {
				jw.indexDocument(msg.Data[idx])
			}
		} else {
			for idx := range msg.Data {
				jw.updateDocument(msg.Data[idx])
			}
		}
	}

	return nil
}

func (jw JobWorker) Stop(context.Context) error {
	jw.log.Debug("JobWorker stop....")
	return jw.kafkaReader.Close()
}

func (jw JobWorker) indexDocument(d map[string]interface{}) {
	reviewID := d["review_id"].(string)
	resp, err := jw.esClient.Index(jw.esClient.index).
		Id(reviewID).
		Document(d).
		Do(context.Background())
	if err != nil {
		jw.log.Error("indexing document failed", "err", err)
		return
	}
	jw.log.Debug("index document finished", "result", resp.Result)
}

func (jw JobWorker) updateDocument(d map[string]interface{}) {
	reviewID := d["review_id"].(string)
	resp, err := jw.esClient.Update(jw.esClient.index, reviewID).
		Doc(d).
		Do(context.Background())
	if err != nil {
		jw.log.Error("update document failed", "err", err)
		return
	}
	jw.log.Debug("update document finished", "result", resp.Result)
}
