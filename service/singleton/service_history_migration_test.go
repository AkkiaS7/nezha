package singleton

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nezhahq/nezha/model"
)

// compositeOnlyServiceHistory is ServiceHistory as the release that dropped
// the single-column created_at index declared it: only the four-column index.
type compositeOnlyServiceHistory struct {
	ID        uint64    `gorm:"primaryKey"`
	CreatedAt time.Time `gorm:"<-:create;index:idx_server_id_created_at_service_id_avg_delay"`
	UpdatedAt time.Time `gorm:"autoUpdateTime"`
	ServiceID uint64    `gorm:"index:idx_server_id_created_at_service_id_avg_delay"`
	ServerID  uint64    `gorm:"index:idx_server_id_created_at_service_id_avg_delay"`
	AvgDelay  float64   `gorm:"index:idx_server_id_created_at_service_id_avg_delay"`
	Up        uint64
	Down      uint64
	Data      string
}

func (compositeOnlyServiceHistory) TableName() string { return "service_histories" }

// Upgrading from that release rebuilds the created_at index the cleanup
// relies on, besides replacing the four-column index.
func TestMigrateServiceHistoryFromCompositeOnlySchema(t *testing.T) {
	newHistoryCleanupTestDB(t)
	require.NoError(t, DB.Migrator().DropTable(&model.ServiceHistory{}))
	require.NoError(t, DB.AutoMigrate(&compositeOnlyServiceHistory{}))
	require.False(t, DB.Migrator().HasIndex(&model.ServiceHistory{}, createdAtIndex))
	require.NoError(t, DB.Create(&model.ServiceHistory{ServiceID: 1, ServerID: 1, CreatedAt: time.Now()}).Error)

	for range 2 { // the second run finds nothing to do
		require.NoError(t, migrateServiceHistory())
		requireServiceHistoryIndexes(t, false)
	}
	var n int64
	require.NoError(t, DB.Model(&model.ServiceHistory{}).Count(&n).Error)
	require.Equal(t, int64(1), n)
}

// The time-bounded cleanup steps search an index instead of scanning the
// table.
func TestServiceHistoryCleanupStepsUseIndexes(t *testing.T) {
	newHistoryCleanupTestDB(t)
	require.NoError(t, migrateServiceHistory())
	steps := historyCleanupSteps(time.Now(), 7)
	for i, index := range []string{createdAtIndex, serverCreatedAtIndex} {
		q := "SELECT id FROM service_histories WHERE " + steps[i].cond + " LIMIT 5000"
		rows, err := DB.Raw("EXPLAIN QUERY PLAN "+q, steps[i].args...).Rows()
		require.NoError(t, err)
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			require.NoError(t, rows.Scan(&id, &parent, &unused, &detail))
			plan = append(plan, detail)
		}
		require.NoError(t, rows.Close())
		joined := strings.Join(plan, " | ")
		require.Contains(t, joined, "SEARCH service_histories USING", q)
		require.Contains(t, joined, "INDEX "+index+" (", q)
	}
}
