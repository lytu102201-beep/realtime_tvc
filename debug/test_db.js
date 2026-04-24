const { sequelize } = require('../config/database/db_config');
const { getAssetsList, getTimeframeList } = require('../services/trading_service');
async function testConnection() {
    try {
        await sequelize.authenticate();
        console.log('✅ Database connection successful');

        const assets = await getAssetsList();
        console.log(`Assets: ${assets.length} items`);
        console.log(assets.slice(0, 5)); // Hiển thị 5 tài sản đầu tiên

        const timeframes = await getTimeframeList();
        console.log(`Timeframes: ${timeframes.length} items`);
        console.log(timeframes); // Hiển thị tất cả các timeframe

    } catch (error) {
        console.error('❌ Database connection failed:', error.message);
    }
}
testConnection();