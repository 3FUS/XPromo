from sqlalchemy import Column, Integer, String, DATETIME, Index
from sqlalchemy.ext.declarative import declarative_base
from sqlalchemy.dialects.mssql import NVARCHAR

Base = declarative_base()



class XstoreConfigurationAttributes(Base):
    """
    配置模板属性表 - 存储某个 configuration_class 下的 attribute_code 及对应取值
    参照 PromotionAttributes: (configuration_class, attribute_code) 复合主键, attribute_value 存序列化值
    BOOLEAN 存 "true"/"false",多选值存逗号分隔或 JSON 前缀字符串
    """
    __tablename__ = 'xstore_configuration_attributes'
    org_id = Column(String(30), primary_key=True, comment="组织ID")
    configuration_class = Column(String(60), primary_key=True, comment="配置模板类编码")
    attribute_code = Column(String(60), primary_key=True, comment="属性编码")
    attribute_value = Column(String(255), comment="属性值")
    create_time = Column(DATETIME)
    create_user = Column(String(30))
    update_time = Column(DATETIME)
    update_user = Column(String(30))

    __table_args__ = (
        Index('idx_xstore_config_attr_class', 'configuration_class'),
    )



class XstoreConfigurationLocationSegments(Base):
    """
    配置模板与门店分群关联表 - configuration_class 与 SegmentsLocation(segment_id) 的多对多映射
    参照 PromotionLocationSegments: 不建物理外键,通过关联查询与 segments_locations 打通
    """
    __tablename__ = 'xstore_configuration_location_segments'

    org_id = Column(String(30), primary_key=True, comment="组织ID")
    configuration_class = Column(String(60), primary_key=True, comment="配置模板类编码")
    segment_id = Column(Integer, primary_key=True, comment="门店分群ID(segments_locations.segment_id)")
    include = Column(Integer, default=1, comment="是否包含")
    create_time = Column(DATETIME)
    create_user = Column(String(30))
    update_time = Column(DATETIME)
    update_user = Column(String(30))

    __table_args__ = (
        Index('idx_xstore_config_seg_class', 'configuration_class'),
    )