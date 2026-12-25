package io.github.riverbench.ci_worker
package util

import scala.util.matching.Regex

object PurlMaker:
  private val purlPattern = (f"""^${Regex.quote(AppConfig.CiWorker.rbRootUrl)}v/([a-z0-9.]+)/""" +
    """(categories|tasks|profiles)/([a-z0-9-]+)(#.*)?""").r
  
  private val datasetPurlPattern = 
    f"""^${Regex.quote(AppConfig.CiWorker.rbRootUrl)}datasets/([a-z0-9-]+)/([a-z0-9.]+)(#.*)?""".r
    
  private val schemaPurlPattern = 
    f"""^${Regex.quote(AppConfig.CiWorker.rbRootUrl)}schema/([a-z0-9-]+)/?([a-z0-9.]+)?(#.*)?""".r

  private val mainPurlPattern =
    f"""^${Regex.quote(AppConfig.CiWorker.rbRootUrl)}v/([a-z0-9.]+)(#.*)?""".r

  def category(id: String, version: String, subpage: Option[String] = None): String =
    inner(id, version, "categories", subpage)

  def task(id: String, version: String, subpage: Option[String] = None): String = 
    inner(id, version, "tasks", subpage)
  
  def profile(id: String, version: String, subpage: Option[String] = None): String = 
    inner(id, version, "profiles", subpage)

  def dataset(id: String, version: String, subpage: Option[String] = None): String =
    val s = f"${AppConfig.CiWorker.rbRootUrl}datasets/$id/$version"
    subpage.fold(s)(sp => s"$s/$sp")
    
  def schema(id: String, version: String): String =
    f"${AppConfig.CiWorker.rbRootUrl}schema/$id/$version"

  def main(version: String): String =
    if version == "dev" then AppConfig.CiWorker.rbRootUrl
    else f"${AppConfig.CiWorker.rbRootUrl}v/$version"
  
  /**
   * The *-rdfstar profiles were renamed to *-rdf12 in RiverBench 3.0.0.
   * @param id profile ID from any version of RiverBench
   * @return profile ID used in the current version
   */
  def currentProfileId(id: String): String =
    if id.endsWith("-rdfstar") then id.stripSuffix("-rdfstar") + "-rdf12" else id

  private inline def inner(id: String, version: String, kind: String, subpage: Option[String]): String =
    val s = f"${AppConfig.CiWorker.rbRootUrl}v/$version/$kind/$id"
    subpage.fold(s)(sp => s"$s/$sp")
  
  // TODO: after introducing the remaining makers, update DocValue.InternalLink to use this

  case class Purl(id: String, version: String, kind: String, subpage: Option[String] = None):
    def getUrl: String = kind match
      case "datasets" => dataset(id, version, subpage)
      case "schema" => schema(id, version)
      case "main" => main(version)
      case _ => inner(id, version, kind, subpage)

  def unMake(purl: String): Option[Purl] =
    purl match
      case purlPattern(version, kind, id, _) => Some(Purl(id, version, kind))
      case datasetPurlPattern(id, version, _) => Some(Purl(id, version, "datasets"))
      case schemaPurlPattern(id, null, _) => Some(Purl(id, "dev", "schema"))
      case schemaPurlPattern(id, version, _) => Some(Purl(id, version, "schema"))
      case AppConfig.CiWorker.rbRootUrl => Some(Purl("RiverBench", "dev", "main"))
      case mainPurlPattern(version, _) => Some(Purl("RiverBench", version, "main"))
      case _ => None
